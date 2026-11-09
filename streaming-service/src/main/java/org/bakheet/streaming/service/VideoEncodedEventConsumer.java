package org.bakheet.streaming.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.bakheet.streaming.event.VideoEncodedEvent;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

@Service
@RequiredArgsConstructor
@Slf4j
public class VideoEncodedEventConsumer {

    private final RedisTemplate<String, String> redisTemplate;

    private static final String MASTER_PLAYLIST_KEY_PREFIX = "streaming:playlist:";

    /**
     * Listens to video.encoded Kafka topic.
     * Stores master playlist key in Redis when encoding is complete.
     * This allows StreamingService to quickly find the playlist key by movieId.
     */
    @KafkaListener(
            topics = "video.encoded",
            groupId = "streaming-service-group"
    )
    public void consumeVideoEncodedEvent(VideoEncodedEvent event) {
        // Old or malformed events can be replayed from the topic (auto-offset-reset:
        // earliest). Never let a null/blank movieId reach Redis, and never write a
        // "streaming:playlist:null" key.
        if (event == null) {
            log.warn("Ignoring null video.encoded event");
            return;
        }
        if (!StringUtils.hasText(event.getMovieId())) {
            log.warn("Ignoring video.encoded event with missing movieId " +
                    "(success={}, masterPlaylistKey={})",
                    event.isSuccess(), event.getMasterPlaylistKey());
            return;
        }

        String movieId = event.getMovieId();
        log.info("Consumed VideoEncodedEvent for movie: {} success: {}",
                movieId, event.isSuccess());

        if (!event.isSuccess()) {
            log.warn("Encoding failed for movie: {} — {}", movieId, event.getErrorMessage());
            return;
        }

        if (!StringUtils.hasText(event.getMasterPlaylistKey())) {
            log.warn("Ignoring successful video.encoded event without master playlist key " +
                    "for movie: {}", movieId);
            return;
        }

        // Store master playlist key in Redis
        String cacheKey = MASTER_PLAYLIST_KEY_PREFIX + movieId;
        redisTemplate.opsForValue().set(cacheKey, event.getMasterPlaylistKey());
        log.info("Master playlist key stored in Redis for movie: {}", movieId);
    }
}
