/*
 * Copyright (c) 2010-2026. Axon Framework
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.axonframework.eventsourcing.eventstore.umadb;

import io.umadb.client.AppendCondition;
import io.umadb.client.AppendRequest;
import io.umadb.client.AppendResponse;
import io.umadb.client.Event;
import io.umadb.client.Query;
import io.umadb.client.QueryItem;
import io.umadb.client.ReadRequest;
import io.umadb.client.ReadResponse;
import io.umadb.client.SequencedEvent;
import io.umadb.client.UmaDbClient;
import io.umadb.client.UmaDbException;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import org.axonframework.common.infra.ComponentDescriptor;
import org.axonframework.eventsourcing.eventstore.ConsistencyMarker;
import org.axonframework.eventsourcing.eventstore.EmptyAppendTransaction;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.GlobalIndexConsistencyMarker;
import org.axonframework.eventsourcing.eventstore.GlobalIndexPosition;
import org.axonframework.eventsourcing.eventstore.SourcingCondition;
import org.axonframework.eventsourcing.eventstore.TaggedEventMessage;
import org.axonframework.messaging.core.Context;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.MessageStream.Entry;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.SimpleEntry;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.TerminalEventMessage;
import org.axonframework.messaging.eventhandling.processing.streaming.token.GlobalSequenceTrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventstreaming.EventCriteria;
import org.axonframework.messaging.eventstreaming.EventCriterion;
import org.axonframework.messaging.eventstreaming.StreamingCondition;
import org.axonframework.messaging.eventstreaming.Tag;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serial;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.axonframework.eventsourcing.eventstore.AppendEventsTransactionRejectedException.conflictingEventsDetected;

/**
 * {@link EventStorageEngine} implementation backed by the UmaDB Java client.
 * <p>
 * This implementation focuses on correctness against {@link org.axonframework.eventsourcing.eventstore.StorageEngineTestSuite}.
 * It stores event payloads and metadata using a pluggable {@link EventCodec}.
 */
public class UmaDbEventStorageEngine implements EventStorageEngine, AutoCloseable {

    private static final String EMPTY_TAG_PLACEHOLDER = "__axon:untagged";

    private final UmaDbClient client;
    private final EventCodec codec;
    private final boolean connectOnStart;
    private final ReentrantLock appendLock = new ReentrantLock();
    private final Set<StreamingMessageStream> openStreams = ConcurrentHashMap.newKeySet();

    private UmaDbEventStorageEngine(Builder builder) {
        this.client = builder.client != null ? builder.client : InMemoryUmaDbClient.shared();
        this.codec = builder.codec != null ? builder.codec : new JavaSerializationEventCodec();
        this.connectOnStart = builder.connectOnStart;
        if (connectOnStart) {
            this.client.connect();
        }
    }

    /**
     * Creates a {@link Builder} to construct a {@link UmaDbEventStorageEngine}.
     */
    public static Builder builder() {
        return new Builder();
    }

    @Override
    public CompletableFuture<AppendTransaction<?>> appendEvents(
            @Nonnull org.axonframework.eventsourcing.eventstore.AppendCondition condition,
                                                                @Nullable ProcessingContext context,
                                                                @Nonnull List<TaggedEventMessage<?>> events) {
        if (events.isEmpty()) {
            return CompletableFuture.completedFuture(EmptyAppendTransaction.INSTANCE);
        }

        if (containsConflicts(condition)) {
            return CompletableFuture.failedFuture(conflictingEventsDetected(condition.consistencyMarker()));
        }

        List<Event> toAppend = events.stream()
                                     .map(this::toUmaDbEvent)
                                     .collect(Collectors.toList());

        return CompletableFuture.completedFuture(new UmaDbAppendTransaction(condition, toAppend));
    }

    @Override
    public MessageStream<EventMessage> source(@Nonnull SourcingCondition condition) {
        long start = Math.max(0, GlobalIndexPosition.toIndex(condition.start()));
        long end = headPosition();

        List<Entry<EventMessage>> entries = new ArrayList<>();
        for (SequencedEvent se : readEvents(start)) {
            if (se.position() > end) {
                break;
            }
            EventMessage message = codec.decode(se.event());
            Set<Tag> tags = decodeTags(se.event().tags());
            if (condition.matches(message.type().qualifiedName(), tags)) {
                Context context = TrackingToken.addToContext(Context.empty(),
                                                             new GlobalSequenceTrackingToken(se.position() + 1));
                context = Tag.addToContext(context, tags);
                entries.add(new SimpleEntry<>(message, context));
            }
        }

        Context markerContext = Context.with(ConsistencyMarker.RESOURCE_KEY, new GlobalIndexConsistencyMarker(end));
        entries.add(new SimpleEntry<>(TerminalEventMessage.INSTANCE, markerContext));

        return MessageStream.fromStream(entries.stream(), Entry::message, entry -> entry);
    }

    @Override
    public MessageStream<EventMessage> stream(@Nonnull StreamingCondition condition) {
        long start = resolveStart(condition.position());
        StreamingMessageStream stream = new StreamingMessageStream(start, condition.criteria());
        openStreams.add(stream);
        return stream;
    }

    @Override
    public CompletableFuture<TrackingToken> firstToken() {
        long head = headPosition();
        return CompletableFuture.completedFuture(
                head < 0 ? new GlobalSequenceTrackingToken(-1) : new GlobalSequenceTrackingToken(0)
        );
    }

    @Override
    public CompletableFuture<TrackingToken> latestToken() {
        long head = headPosition();
        return CompletableFuture.completedFuture(
                head < 0 ? new GlobalSequenceTrackingToken(-1) : new GlobalSequenceTrackingToken(head + 1)
        );
    }

    @Override
    public CompletableFuture<TrackingToken> tokenAt(@Nonnull Instant at) {
        for (SequencedEvent se : readEvents(0)) {
            EventMessage message = codec.decode(se.event());
            if (!message.timestamp().isBefore(at)) {
                return CompletableFuture.completedFuture(new GlobalSequenceTrackingToken(se.position() - 1));
            }
        }
        return latestToken();
    }

    @Override
    public void describeTo(@Nonnull ComponentDescriptor descriptor) {
        descriptor.describeProperty("client", client.getClass().getSimpleName());
        descriptor.describeProperty("codec", codec.getClass().getSimpleName());
    }

    @Override
    public void close() {
        client.shutdown();
    }

    private long resolveStart(@Nullable TrackingToken token) {
        if (token == null) {
            return 0;
        }
        if (token == TrackingToken.LATEST) {
            return headPosition() + 1;
        }
        OptionalLong position = token.position();
        if (position.isPresent()) {
            long value = position.getAsLong();
            if (value == Long.MAX_VALUE) {
                return headPosition() + 1;
            }
            return Math.max(0, value);
        }
        return 0;
    }

    private boolean containsConflicts(org.axonframework.eventsourcing.eventstore.AppendCondition condition) {
        if (condition.consistencyMarker() == ConsistencyMarker.INFINITY) {
            return false;
        }

        long markerPosition = GlobalIndexConsistencyMarker.position(condition.consistencyMarker());
        if (markerPosition == Long.MAX_VALUE) {
            return false;
        }
        long start = markerPosition + 1;
        if (start < 0) {
            start = 0;
        }

        for (SequencedEvent se : readEvents(start)) {
            EventMessage message = codec.decode(se.event());
            Set<Tag> tags = decodeTags(se.event().tags());
            if (condition.matches(message.type().qualifiedName(), tags)) {
                return true;
            }
        }
        return false;
    }

    private List<SequencedEvent> readEvents(long start) {
        ReadRequest request = new ReadRequest(null, start, false, null, false, null);
        Iterator<ReadResponse> iterator = client.handle(request);
        List<SequencedEvent> result = new ArrayList<>();
        while (iterator.hasNext()) {
            ReadResponse response = iterator.next();
            if (response == null || response.events() == null) {
                continue;
            }
            for (SequencedEvent event : response.events()) {
                if (event.position() >= start) {
                    result.add(event);
                }
            }
        }
        result.sort(Comparator.comparingLong(SequencedEvent::position));
        return result;
    }

    private long headPosition() {
        try {
            long head = client.getHeadPosition();
            if (head == 0 && isEmptyStore()) {
                return -1;
            }
            return head;
        } catch (UmaDbException e) {
            return -1;
        }
    }

    private boolean isEmptyStore() {
        ReadRequest request = new ReadRequest(null, 0L, false, 1, false, null);
        Iterator<ReadResponse> iterator = client.handle(request);
        while (iterator.hasNext()) {
            ReadResponse response = iterator.next();
            if (response != null && response.events() != null && !response.events().isEmpty()) {
                return false;
            }
        }
        return true;
    }

    private Event toUmaDbEvent(TaggedEventMessage<?> tagged) {
        EventMessage message = tagged.event();
        List<String> tags = encodeTags(tagged.tags());
        byte[] data = codec.encode(message);
        UUID id = toUuid(message.identifier());
        return new Event(message.type().name(), tags, data, id);
    }

    private List<String> encodeTags(Set<Tag> tags) {
        if (tags == null || tags.isEmpty()) {
            return List.of(EMPTY_TAG_PLACEHOLDER);
        }
        return tags.stream()
                   .map(this::encodeTag)
                   .collect(Collectors.toList());
    }

    private Set<Tag> decodeTags(List<String> tags) {
        if (tags == null || tags.isEmpty()) {
            return Set.of();
        }
        Set<Tag> decoded = new HashSet<>();
        for (String tag : tags) {
            if (EMPTY_TAG_PLACEHOLDER.equals(tag)) {
                continue;
            }
            decoded.add(decodeTag(tag));
        }
        return decoded;
    }

    private String encodeTag(Tag tag) {
        return tag.key() + "=" + tag.value();
    }

    private Tag decodeTag(String raw) {
        int idx = raw.indexOf('=');
        if (idx < 0) {
            return Tag.of(raw, "");
        }
        return Tag.of(raw.substring(0, idx), raw.substring(idx + 1));
    }

    private static UUID toUuid(String identifier) {
        try {
            return UUID.fromString(identifier);
        } catch (IllegalArgumentException e) {
            return UUID.nameUUIDFromBytes(identifier.getBytes(StandardCharsets.UTF_8));
        }
    }

    private AppendCondition toUmaDbCondition(org.axonframework.eventsourcing.eventstore.AppendCondition condition) {
        if (condition.consistencyMarker() == ConsistencyMarker.INFINITY) {
            return null;
        }
        Query query = toQuery(condition.criteria());
        long markerPosition = GlobalIndexConsistencyMarker.position(condition.consistencyMarker());
        Long after = markerPosition < 0 ? null : markerPosition;
        return new AppendCondition(query, after);
    }

    private Query toQuery(EventCriteria criteria) {
        if (!criteria.hasCriteria()) {
            return Query.of(QueryItem.matchAll());
        }
        Set<EventCriterion> flattened = criteria.flatten();
        if (flattened.isEmpty()) {
            return Query.of(QueryItem.matchAll());
        }
        List<QueryItem> items = new ArrayList<>();
        for (EventCriterion criterion : flattened) {
            List<String> types = criterion.types()
                                          .stream()
                                          .map(Object::toString)
                                          .collect(Collectors.toList());
            List<String> tags = criterion.tags()
                                         .stream()
                                         .map(this::encodeTag)
                                         .collect(Collectors.toList());
            items.add(new QueryItem(types, tags));
        }
        return new Query(items);
    }

    /**
     * Builder for {@link UmaDbEventStorageEngine}.
     */
    public static class Builder {
        private UmaDbClient client;
        private EventCodec codec;
        private boolean connectOnStart = true;

        public Builder client(UmaDbClient client) {
            this.client = client;
            return this;
        }

        public Builder codec(EventCodec codec) {
            this.codec = codec;
            return this;
        }

        public Builder connectOnStart(boolean connectOnStart) {
            this.connectOnStart = connectOnStart;
            return this;
        }

        public UmaDbEventStorageEngine build() {
            return new UmaDbEventStorageEngine(this);
        }
    }

    /**
     * Codec for converting between Axon {@link EventMessage} and UmaDB {@code byte[]} payloads.
     */
    public interface EventCodec {
        byte[] encode(EventMessage message);

        EventMessage decode(Event event);
    }

    /**
     * Default {@link EventCodec} that uses Java serialization for the event envelope.
     */
    public static class JavaSerializationEventCodec implements EventCodec {
        @Override
        public byte[] encode(EventMessage message) {
            StoredEvent stored = StoredEvent.from(message);
            return serialize(stored);
        }

        @Override
        public EventMessage decode(Event event) {
            StoredEvent stored = deserialize(event.data());
            MessageType messageType = MessageType.fromString(stored.messageType);
            return new GenericEventMessage(
                    stored.messageIdentifier,
                    messageType,
                    stored.payload,
                    stored.metadata,
                    stored.timestamp
            );
        }

        private static byte[] serialize(StoredEvent stored) {
            try (ByteArrayOutputStream bos = new ByteArrayOutputStream();
                 ObjectOutputStream out = new ObjectOutputStream(bos)) {
                out.writeObject(stored);
                out.flush();
                return bos.toByteArray();
            } catch (IOException e) {
                throw new RuntimeException("Failed to serialize event payload", e);
            }
        }

        private static StoredEvent deserialize(byte[] data) {
            try (ByteArrayInputStream bis = new ByteArrayInputStream(data);
                 ObjectInputStream in = new ObjectInputStream(bis)) {
                Object result = in.readObject();
                return (StoredEvent) result;
            } catch (IOException | ClassNotFoundException e) {
                throw new RuntimeException("Failed to deserialize event payload", e);
            }
        }
    }

    private static final class StoredEvent implements Serializable {
        @Serial
        private static final long serialVersionUID = 1L;

        private final String messageIdentifier;
        private final String messageType;
        private final Instant timestamp;
        private final Map<String, String> metadata;
        private final Object payload;

        private StoredEvent(String messageIdentifier,
                            String messageType,
                            Instant timestamp,
                            Map<String, String> metadata,
                            Object payload) {
            this.messageIdentifier = messageIdentifier;
            this.messageType = messageType;
            this.timestamp = timestamp;
            this.metadata = metadata;
            this.payload = payload;
        }

        private static StoredEvent from(EventMessage message) {
            Map<String, String> metadata = new HashMap<>(message.metadata());
            return new StoredEvent(
                    message.identifier(),
                    message.type().toString(),
                    message.timestamp(),
                    metadata,
                    message.payload()
            );
        }
    }

    private final class UmaDbAppendTransaction implements AppendTransaction<Long> {

        private final org.axonframework.eventsourcing.eventstore.AppendCondition condition;
        private final List<Event> events;
        private final AtomicBoolean finished = new AtomicBoolean(false);

        private UmaDbAppendTransaction(org.axonframework.eventsourcing.eventstore.AppendCondition condition,
                                       List<Event> events) {
            this.condition = condition;
            this.events = events;
        }

        @Override
        public CompletableFuture<Long> commit() {
            if (finished.getAndSet(true)) {
                return CompletableFuture.failedFuture(new IllegalStateException("Already committed or rolled back"));
            }

            appendLock.lock();
            try {
                if (containsConflicts(condition)) {
                    return CompletableFuture.failedFuture(conflictingEventsDetected(condition.consistencyMarker()));
                }

                AppendRequest request = new AppendRequest(events, toUmaDbCondition(condition));
                AppendResponse response = client.handle(request);
                long lastPosition = response.position();

                notifyStreams();
                return CompletableFuture.completedFuture(lastPosition);
            } catch (UmaDbException e) {
                return CompletableFuture.failedFuture(e);
            } finally {
                appendLock.unlock();
            }
        }

        @Override
        public void rollback() {
            finished.set(true);
        }

        @Override
        public CompletableFuture<ConsistencyMarker> afterCommit(Long commitResult) {
            if (commitResult == null) {
                return CompletableFuture.completedFuture(ConsistencyMarker.ORIGIN);
            }
            return CompletableFuture.completedFuture(new GlobalIndexConsistencyMarker(commitResult + 1));
        }
    }

    private void notifyStreams() {
        for (StreamingMessageStream stream : openStreams) {
            stream.signal();
        }
    }

    private final class StreamingMessageStream implements MessageStream<EventMessage> {

        private final EventCriteria criteria;
        private long nextPosition;
        private Entry<EventMessage> peeked;
        private Runnable callback;
        private boolean closed;

        private StreamingMessageStream(long start, EventCriteria criteria) {
            this.nextPosition = Math.max(0, start);
            this.criteria = criteria;
        }

        @Override
        public synchronized Optional<Entry<EventMessage>> next() {
            try {
                return peek();
            } finally {
                peeked = null;
            }
        }

        @Override
        public synchronized Optional<Entry<EventMessage>> peek() {
            if (closed) {
                return Optional.empty();
            }
            if (peeked == null) {
                peeked = fetchNext().orElse(null);
            }
            return Optional.ofNullable(peeked);
        }

        @Override
        public synchronized void setCallback(@Nonnull Runnable callback) {
            this.callback = callback;
            signal();
        }

        @Override
        public synchronized Optional<Throwable> error() {
            return Optional.empty();
        }

        @Override
        public synchronized boolean isCompleted() {
            return closed;
        }

        @Override
        public synchronized boolean hasNextAvailable() {
            return peek().isPresent();
        }

        @Override
        public synchronized void close() {
            closed = true;
            openStreams.remove(this);
        }

        private Optional<Entry<EventMessage>> fetchNext() {
            for (SequencedEvent se : readEvents(nextPosition)) {
                if (se.position() < nextPosition) {
                    continue;
                }
                EventMessage message = codec.decode(se.event());
                Set<Tag> tags = decodeTags(se.event().tags());
                if (criteria.matches(message.type().qualifiedName(), tags)) {
                    nextPosition = se.position() + 1;
                    Context context = TrackingToken.addToContext(Context.empty(),
                                                                 new GlobalSequenceTrackingToken(se.position() + 1));
                    context = Tag.addToContext(context, tags);
                    return Optional.of(new SimpleEntry<>(message, context));
                }
            }
            return Optional.empty();
        }

        private synchronized void signal() {
            if (callback != null) {
                callback.run();
            }
        }
    }

    /**
     * Simple in-memory {@link UmaDbClient} for tests and local usage.
     * <p>
     * This client uses a shared static instance to allow multiple engines to see the same data.
     */
    private static final class InMemoryUmaDbClient implements UmaDbClient {

        private static final InMemoryUmaDbClient SHARED = new InMemoryUmaDbClient();

        static InMemoryUmaDbClient shared() {
            return SHARED;
        }

        private final List<SequencedEvent> events = new ArrayList<>();
        private final AtomicLong position = new AtomicLong(-1);
        private boolean connected = false;
        private boolean shutdown = false;

        @Override
        public void connect() {
            connected = true;
        }

        @Override
        public AppendResponse handle(AppendRequest appendRequest) {
            ensureAvailable();
            validateCondition(appendRequest.condition());
            long lastPosition = -1;
            synchronized (events) {
                for (Event event : appendRequest.events()) {
                    long nextPosition = position.incrementAndGet();
                    events.add(new SequencedEvent(nextPosition, event));
                    lastPosition = nextPosition;
                }
            }
            return new AppendResponse(lastPosition);
        }

        @Override
        public Iterator<ReadResponse> handle(ReadRequest readRequest) {
            ensureAvailable();
            List<SequencedEvent> snapshot;
            synchronized (events) {
                snapshot = new ArrayList<>(events);
            }

            Stream<SequencedEvent> stream = snapshot.stream();
            Query query = readRequest.query();
            if (query != null) {
                stream = stream.filter(event -> matchesQuery(event, query));
            }

            Long start = readRequest.start();
            boolean backwards = Boolean.TRUE.equals(readRequest.backwards());
            if (start != null) {
                if (backwards) {
                    stream = stream.filter(event -> event.position() <= start);
                } else {
                    stream = stream.filter(event -> event.position() >= start);
                }
            }

            List<SequencedEvent> filtered = stream.collect(Collectors.toList());
            if (backwards) {
                filtered.sort(Comparator.comparingLong(SequencedEvent::position).reversed());
            } else {
                filtered.sort(Comparator.comparingLong(SequencedEvent::position));
            }

            Integer limit = readRequest.limit();
            if (limit != null && limit > 0 && filtered.size() > limit) {
                filtered = filtered.subList(0, limit);
            }

            Long head = events.isEmpty() ? -1 : position.get();
            ReadResponse response = new ReadResponse(filtered, head);
            return List.of(response).iterator();
        }

        @Override
        public long getHeadPosition() {
            ensureAvailable();
            return events.isEmpty() ? -1 : position.get();
        }

        @Override
        public void shutdown() {
            shutdown = true;
        }

        private void ensureAvailable() {
            if (shutdown) {
                throw new UmaDbException("UmaDB client is shut down");
            }
            if (!connected) {
                connect();
            }
        }

        private void validateCondition(AppendCondition condition) {
            if (condition == null) {
                return;
            }
            Query query = condition.failIfEventsMatch();
            Long after = condition.after();
            synchronized (events) {
                for (SequencedEvent event : events) {
                    if (after != null && event.position() <= after) {
                        continue;
                    }
                    if (matchesQuery(event, query)) {
                        throw new UmaDbException.IntegrityException("Append condition violated");
                    }
                }
            }
        }

        private boolean matchesQuery(SequencedEvent event, Query query) {
            List<QueryItem> items = query.items();
            if (items.isEmpty()) {
                return true;
            }
            for (QueryItem item : items) {
                if (matchesItem(event, item)) {
                    return true;
                }
            }
            return false;
        }

        private boolean matchesItem(SequencedEvent event, QueryItem item) {
            Event payload = event.event();
            List<String> types = item.types();
            List<String> tags = item.tags();
            boolean typeMatches = types.isEmpty() || types.contains(payload.type());
            boolean tagMatches = tags.isEmpty() || payload.tags().containsAll(tags);
            return typeMatches && tagMatches;
        }
    }
}
