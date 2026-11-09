package org.bakheet.video.controller;


import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.bakheet.video.service.VideoService;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;

import java.io.IOException;

@RestController
@RequestMapping("/api/v1/videos")
@RequiredArgsConstructor
@Slf4j
public class VideoController {

    private final VideoService videoService;

    /**
     * Upload video file for a movie.
     * Accepts multipart file upload.
     * <p>
     * POST /api/v1/videos/upload/{movieId}
     */
    @PostMapping(value = "/upload/{movieId}",
            consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public ResponseEntity<String> uploadVideo(
            @PathVariable String movieId,
            @RequestParam("file") MultipartFile file) {

        log.info("Video upload request for movie: {} file size: {}MB",
                movieId, file.getSize() / (1024 * 1024));

        if (file.isEmpty()) {
            return ResponseEntity.badRequest().body("File is empty");
        }

        try {
            String videoKey = videoService.uploadVideo(movieId, file);

            return ResponseEntity.ok(
                    "Video uploaded successfully! Key: " + videoKey +
                            " — Encoding started automatically via Kafka"
            );
        } catch (IllegalArgumentException ex) {
            return ResponseEntity.badRequest().body(ex.getMessage());
        } catch (IOException ex) {
            log.error("Failed to upload video for movie: {}", movieId, ex);
            return ResponseEntity.internalServerError()
                    .body("Failed to upload video: " + ex.getMessage());
        }
    }
}
