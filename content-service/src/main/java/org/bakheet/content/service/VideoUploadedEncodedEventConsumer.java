package org.bakheet.content.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.bakheet.content.exception.MovieNotFoundException;
import org.bakheet.content.model.VideoStatus;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.Map;

@Service
@Slf4j
@RequiredArgsConstructor
public class VideoUploadedEncodedEventConsumer {

    private static final String VIDEO_UPLOADED_TOPIC = "video.uploaded";
    private static final String VIDEO_ENCODED_TOPIC = "video.encoded";

    private final ContentService contentService;

    @KafkaListener(
            topics = VIDEO_UPLOADED_TOPIC,
            groupId = "content-service-group"
    )
    public void consumerVideoUploadedEvent(
            @Payload Map<String, Object> payload) {
        String movieId = asString(payload.get("movieId"));
        String videoKey = asString(payload.get("videoKey"));

        if (movieId == null || videoKey == null) {
            log.warn("Ignoring invalid video.uploaded event: {}", payload);
            return;
        }

        log.info("Video uploaded for movie: {} key: {}", movieId, videoKey);
        try {
            contentService.updateVideoKey(movieId, videoKey);
        } catch (MovieNotFoundException ex) {
            log.warn("video.uploaded references unknown movie: {}", movieId);
        }
    }

    @KafkaListener(
            topics = VIDEO_ENCODED_TOPIC,
            groupId = "content-service-group"
    )
    public void consumeVideoEncodedEvent(
            @Payload Map<String, Object> payload) {
        String movieId = asString(payload.get("movieId"));

        if (movieId == null) {
            log.warn("Ignoring invalid video.encoded event: {}", payload);
            return;
        }

        boolean success = Boolean.TRUE.equals(payload.get("success"));

        try {
            if (success) {
                String hlsUrl = asString(payload.get("hlsUrl"));
                if (hlsUrl == null) {
                    log.warn("video.encoded reported success without hlsUrl for movie: {}",
                            movieId);
                    return;
                }
                contentService.updateHlsUrl(movieId, hlsUrl);
            } else {
                String errorMessage = asString(payload.get("errorMessage"));
                log.error("Encoding failed for movie: {} - {}", movieId, errorMessage);
                contentService.updateVideoStatus(movieId, VideoStatus.FAILED);
            }
        } catch (MovieNotFoundException ex) {
            log.warn("video.encoded references unknown movie: {}", movieId);
        }
    }

    private static String asString(Object value) {
        if (value == null) {
            return null;
        }
        String text = value.toString().trim();
        return text.isEmpty() ? null : text;
    }
}
