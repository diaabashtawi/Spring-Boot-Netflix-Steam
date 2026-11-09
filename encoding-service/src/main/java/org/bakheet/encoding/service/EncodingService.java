package org.bakheet.encoding.service;


import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.bakheet.encoding.event.VideoEncodedEvent;
import org.bakheet.encoding.event.VideoUploadedEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;

@Service
@RequiredArgsConstructor
@Slf4j
public class EncodingService {

    private final S3Client s3Client;
    private final KafkaTemplate<String, VideoEncodedEvent> kafkaTemplate;

    @Value("${aws.s3.bucket-name}")
    private String bucketName;

    @Value("${ffmpeg.path}")
    private String ffmpegPath;

    @Value("${encoding.temp-dir}")
    private String tempDir;

    private static final String VIDEO_ENCODED_TOPIC = "video.encoded";
    private static final int AUDIO_BITRATE_KBPS = 128;

    // Video qualities to encode: {width, videoBitrateKbps, height}
    private static final List<int[]> VIDEO_QUALITIES = List.of(
            new int[]{1920, 5000, 1080},  // 1080p — 5000k bitrate
            new int[]{1280, 2800, 720},   // 720p  — 2800k bitrate
            new int[]{854,  1400, 480},   // 480p  — 1400k bitrate
            new int[]{640,  800,  360}    // 360p  — 800k bitrate
    );

    /**
     * Main encoding pipeline.
     *
     * Steps:
     * 1. Download raw video from S3
     * 2. Encode to multiple qualities using FFmpeg
     * 3. Generate HLS playlist (.m3u8) for each quality
     * 4. Create master playlist
     * 5. Upload all encoded files back to S3
     * 6. Publish VideoEncodedEvent to Kafka
     */
    public void encodeVideo(VideoUploadedEvent event) {
        // Stale or malformed video.uploaded events are replayed whenever this
        // consumer group is reset (auto-offset-reset: earliest). Never start a job,
        // or publish a failure event, for an event without a movie ID.
        if (event == null) {
            log.warn("Ignoring null video.uploaded event");
            return;
        }
        if (!StringUtils.hasText(event.getMovieId())
                || !StringUtils.hasText(event.getVideoKey())) {
            log.warn("Ignoring invalid video.uploaded event: movieId={}, videoKey={}",
                    event.getMovieId(), event.getVideoKey());
            return;
        }

        String movieId = event.getMovieId();
        // Use the bucket the uploader actually wrote to; the configured bucket is
        // only a fallback for older events that did not carry one.
        String sourceBucket = StringUtils.hasText(event.getBucketName())
                ? event.getBucketName()
                : bucketName;

        log.info("Starting encoding pipeline for movie: {} bucket: {} key: {}",
                movieId, sourceBucket, event.getVideoKey());

        // Unique directory per job so concurrent jobs for the same movie
        // cannot overwrite each other's files.
        String jobDir = Paths.get(tempDir, movieId + "-" + UUID.randomUUID())
                .toString();

        try {
            // Create temp directories
            Files.createDirectories(Paths.get(jobDir));
            Files.createDirectories(Paths.get(jobDir, "encoded"));

            // Step 1: Download raw video from S3
            Path localVideoPath = Paths.get(jobDir, "raw_video");
            downloadFromS3(sourceBucket, event.getVideoKey(), localVideoPath);
            log.info("Raw video downloaded to: {}", localVideoPath);

            // Step 2 & 3: Encode to multiple qualities + generate HLS
            for (int[] quality : VIDEO_QUALITIES) {
                int width = quality[0];
                int bitrate = quality[1];
                int height = quality[2];

                Path qualityDir = Paths.get(jobDir, "encoded", height + "p");
                Files.createDirectories(qualityDir);

                encodeToHLS(localVideoPath, qualityDir, width, height, bitrate);
                log.info("Encoded {}p successfully", height);
            }

            // Step 4: Generate master playlist
            Path masterPlaylistPath = Paths.get(jobDir, "encoded", "master.m3u8");
            generateMasterPlaylist(masterPlaylistPath);
            log.info("Master playlist generated");

            // Step 5: Upload all encoded files to S3
            String encodedPrefix = "encoded/" + movieId + "/";
            uploadEncodedFilesToS3(Paths.get(jobDir, "encoded"), encodedPrefix);
            log.info("All encoded files uploaded to S3");

            // Step 6: Publish VideoEncodedEvent
            String masterPlaylistKey = encodedPrefix + "master.m3u8";
            String hlsUrl = "https://" + bucketName + ".s3.amazonaws.com/" + masterPlaylistKey;

            VideoEncodedEvent encodedEvent = new VideoEncodedEvent(
                    movieId,
                    hlsUrl,
                    masterPlaylistKey,
                    true,
                    null
            );

            kafkaTemplate.send(VIDEO_ENCODED_TOPIC, movieId, encodedEvent);
            log.info("VideoEncodedEvent published for movie: {}", movieId);

        } catch (S3Exception e) {
            if (e.statusCode() == 404) {
                // Typically a replayed event whose raw object has since been deleted.
                log.warn("Raw video no longer exists in S3 for movie: {} (bucket={}, key={})",
                        movieId, sourceBucket, event.getVideoKey());
                publishFailureEvent(movieId,
                        "Raw video not found in S3: " + event.getVideoKey());
            } else {
                log.error("S3 error while encoding movie: {}", movieId, e);
                publishFailureEvent(movieId, e.getMessage());
            }

        } catch (Exception e) {
            log.error("Encoding failed for movie: {}", movieId, e);
            publishFailureEvent(movieId, e.getMessage());

        } finally {
            // Cleanup temp files
            cleanupTempFiles(jobDir);
        }
    }

    /**
     * Publish a failure event so downstream services can mark the movie as failed.
     */
    private void publishFailureEvent(String movieId, String errorMessage) {
        VideoEncodedEvent failureEvent = new VideoEncodedEvent(
                movieId,
                null,
                null,
                false,
                errorMessage
        );
        kafkaTemplate.send(VIDEO_ENCODED_TOPIC, movieId, failureEvent);
    }

    /**
     * Download file from S3 to local path.
     */
    private void downloadFromS3(String sourceBucket, String s3Key, Path localPath)
            throws IOException {
        Files.createDirectories(localPath.getParent());

        GetObjectRequest getObjectRequest = GetObjectRequest.builder()
                .bucket(sourceBucket)
                .key(s3Key)
                .build();

        s3Client.getObject(getObjectRequest, localPath);

        if (!Files.exists(localPath) || Files.size(localPath) == 0) {
            throw new IllegalStateException(
                    "Downloaded video is empty for key: " + s3Key);
        }
    }

    /**
     * Encode video to HLS format using FFmpeg.
     *
     * FFmpeg command creates:
     * - Multiple .ts segment files (10 seconds each)
     * - A .m3u8 playlist file for this quality
     */
    private void encodeToHLS(Path inputPath, Path outputDir,
                             int width, int height, int bitrate)
            throws IOException, InterruptedException {

        Path playlistPath = outputDir.resolve("playlist.m3u8");
        Path segmentPattern = outputDir.resolve("segment_%03d.ts");

        // Scale while preserving the aspect ratio, then pad to the exact size.
        String scaleFilter = String.format(
                "scale=%d:%d:force_original_aspect_ratio=decrease," +
                        "pad=%d:%d:(ow-iw)/2:(oh-ih)/2,setsar=1",
                width, height, width, height);

        // FFmpeg command for HLS encoding
        List<String> command = Arrays.asList(
                ffmpegPath,
                "-y",                                     // Overwrite output files
                "-i", inputPath.toString(),               // Input file
                "-vf", scaleFilter,                       // Scale to resolution
                "-c:v", "libx264",                        // Video codec
                "-b:v", bitrate + "k",                    // Video bitrate
                "-c:a", "aac",                            // Audio codec
                "-b:a", AUDIO_BITRATE_KBPS + "k",         // Audio bitrate
                "-hls_time", "10",                        // 10 second segments
                "-hls_list_size", "0",                    // Keep all segments
                "-hls_segment_filename", segmentPattern.toString(),
                "-f", "hls",                              // Output format HLS
                playlistPath.toString()                   // Output playlist
        );

        ProcessBuilder processBuilder = new ProcessBuilder(command);
        processBuilder.redirectErrorStream(true);
        processBuilder.inheritIO();
        Process process = processBuilder.start();

        int exitCode = process.waitFor();
        if (exitCode != 0) {
            throw new IllegalStateException(
                    "FFmpeg encoding failed with exit code: " + exitCode);
        }
    }

    /**
     * Generate master HLS playlist that references all quality playlists.
     * This is the file the video player downloads first.
     */
    private void generateMasterPlaylist(Path masterPlaylistPath) throws IOException {
        StringBuilder master = new StringBuilder();
        master.append("#EXTM3U\n");
        master.append("#EXT-X-VERSION:3\n\n");

        // Add each quality to master playlist
        for (int[] quality : VIDEO_QUALITIES) {
            int width = quality[0];
            int bitrate = quality[1];
            int height = quality[2];

            master.append("#EXT-X-STREAM-INF:BANDWIDTH=")
                    .append((bitrate + AUDIO_BITRATE_KBPS) * 1000)
                    .append(",RESOLUTION=").append(width).append("x").append(height)
                    .append(",CODECS=\"avc1.42e01e,mp4a.40.2\"\n");
            master.append(height).append("p/playlist.m3u8\n\n");
        }

        Files.writeString(masterPlaylistPath, master.toString());
    }

    /**
     * Upload all encoded files from local directory to S3.
     */
    private void uploadEncodedFilesToS3(Path localDir, String s3Prefix) {
        uploadDirectoryToS3(localDir.toFile(), localDir.toString(), s3Prefix);
    }

    private void uploadDirectoryToS3(File dir, String baseDir, String s3Prefix) {
        File[] files = dir.listFiles();
        if (files == null) {
            return;
        }

        for (File file : files) {
            if (file.isDirectory()) {
                uploadDirectoryToS3(file, baseDir, s3Prefix);
            } else {
                String relativePath = file.getAbsolutePath()
                        .substring(baseDir.length() + 1)
                        .replace("\\", "/");

                String s3Key = s3Prefix + relativePath;

                PutObjectRequest putRequest = PutObjectRequest.builder()
                        .bucket(bucketName)
                        .key(s3Key)
                        .contentType(resolveContentType(file.getName()))
                        .build();

                s3Client.putObject(putRequest, RequestBody.fromFile(file));

                log.debug("Uploaded: {}", s3Key);
            }
        }
    }

    private static String resolveContentType(String fileName) {
        if (fileName.endsWith(".m3u8")) {
            return "application/vnd.apple.mpegurl";
        }
        if (fileName.endsWith(".ts")) {
            return "video/mp2t";
        }
        return "application/octet-stream";
    }

    /**
     * Clean up temp files after encoding.
     */
    private void cleanupTempFiles(String jobDir) {
        Path dirPath = Paths.get(jobDir);
        if (!Files.exists(dirPath)) {
            return;
        }

        try (Stream<Path> paths = Files.walk(dirPath)) {
            paths.sorted(Comparator.reverseOrder())
                    .map(Path::toFile)
                    .forEach(File::delete);
            log.info("Temp files cleaned up for job: {}", jobDir);
        } catch (IOException e) {
            log.warn("Failed to cleanup temp files: {}", e.getMessage());
        }
    }
}
