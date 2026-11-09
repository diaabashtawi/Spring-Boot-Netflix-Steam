package org.bakheet.video.service;


import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.bakheet.video.event.VideoUploadedEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;
import org.springframework.web.multipart.MultipartFile;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.io.IOException;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class VideoService {

    private final S3Client s3Client;
    private final KafkaTemplate<String, VideoUploadedEvent> kafkaTemplate;

    @Value("${aws.s3.bucket-name}")
    private String bucketName;

    private static final String VIDEO_UPLOADED_TOPIC = "video.uploaded";
    private static final String DEFAULT_CONTENT_TYPE = "application/octet-stream";

    /**
     * Upload video to AWS S3 and publish VideoUploadedEvent to Kafka.
     * <p>
     * Flow:
     * 1. Receive multipart video file
     * 2. Generate unique S3 key
     * 3. Upload to S3
     * 4. Publish VideoUploadedEvent to Kafka
     * 5. Encoding Service picks up and starts FFmpeg
     */
    public String uploadVideo(String movieId, MultipartFile file) throws IOException {
        if (movieId == null || movieId.isBlank()) {
            throw new IllegalArgumentException("Movie ID is required");
        }
        if (file == null || file.isEmpty()) {
            throw new IllegalArgumentException("Video file is required");
        }

        String originalFileName = sanitizeFileName(file.getOriginalFilename());
        log.info("Starting video upload for movie: {} file: {}",
                movieId, originalFileName);

        // Generate unique S3 key for raw video
        // Format: raw/movieId/uuid_filename
        String videoKey = "raw/" + movieId + "/" +
                UUID.randomUUID() + "_" + originalFileName;

        // Upload to S3
        log.info("Uploading to S3 with key: {}", videoKey);

        String contentType = StringUtils.hasText(file.getContentType())
                ? file.getContentType()
                : DEFAULT_CONTENT_TYPE;

        PutObjectRequest putObjectRequest = PutObjectRequest.builder()
                .bucket(bucketName)
                .key(videoKey)
                .contentType(contentType)
                .contentLength(file.getSize())
                .build();

        s3Client.putObject(putObjectRequest,
                RequestBody.fromInputStream(file.getInputStream(), file.getSize()));

        log.info("Video uploaded to S3 successfully. Key: {}", videoKey);

        // Publish event to Kafka
        // Encoding Service will consume this and start FFmpeg processing
        VideoUploadedEvent event = new VideoUploadedEvent(
                movieId,
                videoKey,
                bucketName,
                originalFileName,
                file.getSize()
        );

        kafkaTemplate.send(VIDEO_UPLOADED_TOPIC, movieId, event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish VideoUploadedEvent for movie: {}",
                                movieId, ex);
                    } else {
                        log.info("VideoUploadedEvent published for movie: {}", movieId);
                    }
                });

        return videoKey;
    }

    /**
     * Strip any path components and characters that are unsafe in an S3 key.
     */
    private static String sanitizeFileName(String originalFileName) {
        if (!StringUtils.hasText(originalFileName)) {
            return "video";
        }
        String cleaned = StringUtils.cleanPath(originalFileName)
                .replace("\\", "/");
        cleaned = cleaned.substring(cleaned.lastIndexOf('/') + 1);
        cleaned = cleaned.replaceAll("[^a-zA-Z0-9._-]", "_");
        return cleaned.isBlank() ? "video" : cleaned;
    }
}
