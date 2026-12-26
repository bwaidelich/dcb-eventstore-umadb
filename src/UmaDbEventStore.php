<?php

declare(strict_types=1);

namespace Wwwision\DCBEventStoreUmaDb;

use DateTimeImmutable;
use Psr\Clock\ClockInterface;
use RuntimeException;
use UmaDB\AppendCondition as UmaDBAppendCondition;
use UmaDB\Client as UmaDBClient;
use UmaDB\Event as UmaDBEvent;
use UmaDB\Exception\IntegrityException as UmaDBIntegrityException;
use UmaDB\Query as UmaDBQuery;
use UmaDB\QueryItem as UmaDBQueryItem;
use UmaDB\SequencedEvent as UmaDBSequencedEvent;
use Webmozart\Assert\Assert;
use Wwwision\DCBEventStore\AppendCondition\AppendCondition;
use Wwwision\DCBEventStore\Event\Event;
use Wwwision\DCBEventStore\Event\Events;
use Wwwision\DCBEventStore\Event\Tags;
use Wwwision\DCBEventStore\EventStore;
use Wwwision\DCBEventStore\Exceptions\ConditionalAppendFailed;
use Wwwision\DCBEventStore\Query\Query;
use Wwwision\DCBEventStore\ReadOptions;
use Wwwision\DCBEventStore\SequencedEvent\SequencedEvent;
use Wwwision\DCBEventStore\SequencedEvent\SequencedEvents;
use Wwwision\DCBEventStore\SequencedEvent\SequencePosition;

final readonly class UmaDbEventStore implements EventStore
{
    /**
     * Reserved key under which the event's recording timestamp is stored in the native UmaDB metadata field.
     * The namespaced key avoids collisions with user-provided {@see EventMetadata} keys.
     */
    private const RECORDED_AT_METADATA_KEY = 'umadb:recordedAt';

    public function __construct(
        private UmaDBClient $client,
        private ClockInterface $clock,
    ) {
    }

    /**
     * @param string $url UmaDB gRPC Url, including port, e.g. `http://127.0.0.1:50051`
     * @param string|null $apiKey Optional API KEY, see https://umadb.io/cli.html
     * @param string|null $caPath Optional path to CA certificate, see https://umadb.io/cli.html
     * @param int|null $batchSize Optional number of events to read at once
     * @param ClockInterface|null $clock Optional custom clock for event timestamps
     */
    public static function create(
        string $url,
        string|null $apiKey = null,
        string|null $caPath = null,
        int|null $batchSize = null,
        ClockInterface|null $clock = null,
    ): self {
        if ($clock === null) {
            $clock = new class implements ClockInterface {
                public function now(): DateTimeImmutable
                {
                    return new DateTimeImmutable();
                }
            };
        }
        if (!class_exists(UmaDBClient::class)) {
            throw new RuntimeException(sprintf('Class "%s" does not exist. Is the wwwision/umadb extension installed?', UmaDBClient::class), 1767085778);
        }
        $client = new UmaDBClient($url, $caPath, $batchSize, $apiKey);
        return new self($client, $clock);
    }

    public function read(Query $query, ?ReadOptions $options = null): SequencedEvents
    {
        $convertedQuery = $this->convertQuery($query);
        $umaSequencedEvents = $this->client->read(
            query: $convertedQuery,
            start: $options->from->value ?? null,
            backwards: $options->backwards ?? null,
            limit: $options->limit ?? null,
        );
        return SequencedEvents::create(static function () use ($umaSequencedEvents) {
            foreach ($umaSequencedEvents as $umaSequencedEvent) {
                yield self::convertEvent($umaSequencedEvent);
            }
        });
    }

    public function head(): SequencePosition|null
    {
        try {
            $head = $this->client->head();
        } catch (\Throwable $e) {
            throw new RuntimeException(sprintf('Failed to determine the head: %s', $e->getMessage()), 1798293601, $e);
        }
        return $head !== null ? SequencePosition::fromInteger($head) : null;
    }

    public function append(Event|Events $events, ?AppendCondition $condition = null): SequencePosition
    {
        if ($events instanceof Event) {
            $events = Events::fromArray([$events]);
        }
        Assert::minCount($events, 1, 'At least one event is required to append');
        $convertedEvents = [];
        foreach ($events as $event) {
            $metadata = [];
            foreach ($event->metadata->value as $key => $value) {
                $metadata[$key] = json_encode($value, JSON_THROW_ON_ERROR);
            }
            $metadata[self::RECORDED_AT_METADATA_KEY] = $this->clock->now()->format(DATE_ATOM);
            $convertedEvents[] = new UmaDBEvent(
                event_type: $event->type->value,
                data: $event->data->value,
                tags: $event->tags->toStrings(),
                uuid: isset($event->metadata->value['id']) && is_string($event->metadata->value['id']) ? $event->metadata->value['id'] : null,
                metadata: $metadata,
            );
        }

        $convertedCondition = null;
        if ($condition !== null) {
            $convertedCondition = new UmaDBAppendCondition(
                fail_if_events_match: $this->convertQuery($condition->failIfEventsMatch),
                after: $condition->after->value ?? null,
            );
        }
        try {
            $position = $this->client->append($convertedEvents, $convertedCondition);
        } catch (\Throwable $e) {
            if ($e instanceof UmaDBIntegrityException && $condition !== null) {
                throw $condition->after !== null ? ConditionalAppendFailed::becauseMatchingEventsExistAfterSequencePosition($condition->after) : ConditionalAppendFailed::becauseMatchingEventsExist();
            }
            throw new RuntimeException(sprintf('Exception while appending events: %s', $e->getMessage()), 1764013361, $e);
        }
        return SequencePosition::fromInteger($position);
    }

    private function convertQuery(Query $query): UmaDBQuery
    {
        $queryItems = [];
        foreach ($query as $item) {
            $queryItems[] = new UmaDBQueryItem(
                types: $item->eventTypes?->toStringArray() ?? [],
                tags: $item->tags?->toStrings() ?? []
            );
        }
        return new UmaDBQuery($queryItems);
    }

    private static function convertEvent(UmaDBSequencedEvent $sequencedEvent): SequencedEvent
    {
        $umaDbEvent = $sequencedEvent->getEvent();
        $metadata = [];
        $recordedAt = null;
        foreach ($umaDbEvent->getMetadata() as $key => $value) {
            if ($key === self::RECORDED_AT_METADATA_KEY) {
                $recordedAt = DateTimeImmutable::createFromFormat(DATE_ATOM, $value);
                continue;
            }
            $metadata[$key] = json_decode($value, true, 512, JSON_THROW_ON_ERROR);
        }
        Assert::isInstanceOf($recordedAt, DateTimeImmutable::class, 'Failed to read recording timestamp of sequenced event');
        return new SequencedEvent(
            SequencePosition::fromInteger($sequencedEvent->getPosition()),
            $recordedAt,
            Event::create(
                type: $umaDbEvent->getEventType(),
                data: $umaDbEvent->getData(),
                tags: Tags::fromArray(iterator_to_array($umaDbEvent->getTags())),
                metadata: $metadata,
            ),
        );
    }
}
