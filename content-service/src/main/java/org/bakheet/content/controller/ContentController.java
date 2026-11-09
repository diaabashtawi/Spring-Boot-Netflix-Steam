package org.bakheet.content.controller;


import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.bakheet.content.dto.MovieRequest;
import org.bakheet.content.dto.MovieResponse;
import org.bakheet.content.dto.VideoAssetRequest;
import org.bakheet.content.model.Genre;
import org.bakheet.content.service.ContentService;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/v1/movies")
@RequiredArgsConstructor
@Slf4j
public class ContentController {

    private final ContentService contentService;

    // Add new movie to catalog
    @PostMapping
    public ResponseEntity<MovieResponse> addMovie(
            @Valid @RequestBody MovieRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(contentService.addMovie(request));
    }

    // Get all movies
    @GetMapping
    public ResponseEntity<List<MovieResponse>> getAllMovies() {
        return ResponseEntity.ok(contentService.getAllMovies());
    }

    // Get movie by ID
    @GetMapping("/{movieId}")
    public ResponseEntity<MovieResponse> getMovieById(
            @PathVariable String movieId) {
        return ResponseEntity.ok(contentService.getMovieById(movieId));
    }

    // Get movies by genre
    @GetMapping("/genre/{genre}")
    public ResponseEntity<List<MovieResponse>> getMoviesByGenre(
            @PathVariable Genre genre) {
        return ResponseEntity.ok(contentService.getMoviesByGenre(genre));
    }

    // Search movies by title
    @GetMapping("/search")
    public ResponseEntity<List<MovieResponse>> searchMovies(
            @RequestParam String title) {
        return ResponseEntity.ok(contentService.searchMovies(title));
    }

    /**
     * Attach an already uploaded/encoded video to an existing movie.
     * <p>
     * PUT /api/v1/movies/{movieId}/video
     * <pre>
     * {
     *   "videoKey": "raw/{movieId}/video.mp4",
     *   "hlsUrl": "https://bucket.s3.amazonaws.com/encoded/{movieId}/master.m3u8"
     * }
     * </pre>
     */
    @PutMapping("/{movieId}/video")
    public ResponseEntity<MovieResponse> attachVideo(
            @PathVariable String movieId,
            @RequestBody VideoAssetRequest request) {
        return ResponseEntity.ok(contentService.attachVideo(movieId, request));
    }
}
