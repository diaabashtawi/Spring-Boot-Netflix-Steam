package org.bakheet.content.service;


import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.bakheet.content.dto.MovieRequest;
import org.bakheet.content.dto.MovieResponse;
import org.bakheet.content.dto.VideoAssetRequest;
import org.bakheet.content.exception.MovieNotFoundException;
import org.bakheet.content.model.Genre;
import org.bakheet.content.model.Movie;
import org.bakheet.content.model.VideoStatus;
import org.bakheet.content.repository.MovieRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
@RequiredArgsConstructor
@Slf4j
public class ContentService {

    private final MovieRepository movieRepository;

    /**
     * Add a new movie to the catalog.
     * <p>
     * A movie can optionally be created with an existing {@code videoKey} and/or
     * {@code hlsUrl}. When neither is provided the movie starts in
     * {@link VideoStatus#PENDING} and is completed later by the upload/encoding
     * pipeline (video-service → encoding-service → Kafka → this service).
     */
    @Transactional
    public MovieResponse addMovie(MovieRequest request) {
        log.info("Adding new movie: {}", request.getTitle());

        Movie movie = new Movie();
        movie.setTitle(request.getTitle());
        movie.setDescription(request.getDescription());
        movie.setGenre(request.getGenre());
        movie.setDirector(request.getDirector());
        movie.setCast(request.getCast());
        movie.setReleaseYear(request.getReleaseYear() != null
                ? request.getReleaseYear() : 0);
        movie.setRating(request.getRating() != null
                ? request.getRating() : 0.0);
        movie.setThumbnailUrl(request.getThumbnailUrl());
        movie.setDurationMinutes(request.getDurationMinutes() != null
                ? request.getDurationMinutes() : 0);
        movie.setVideoKey(trimToNull(request.getVideoKey()));
        movie.setHlsUrl(trimToNull(request.getHlsUrl()));
        movie.setVideoStatus(resolveVideoStatus(movie.getVideoKey(), movie.getHlsUrl()));

        Movie savedMovie = movieRepository.save(movie);
        log.info("Movie added with ID: {}", savedMovie.getId());

        return mapToResponse(savedMovie);
    }

    /**
     * Get all movies in the catalog.
     */
    @Transactional(readOnly = true)
    public List<MovieResponse> getAllMovies() {
        return movieRepository.findAll()
                .stream()
                .map(this::mapToResponse)
                .toList();
    }

    /**
     * Get movie by ID.
     */
    @Transactional(readOnly = true)
    public MovieResponse getMovieById(String movieId) {
        return mapToResponse(findMovieById(movieId));
    }

    /**
     * Get movies by genre.
     */
    @Transactional(readOnly = true)
    public List<MovieResponse> getMoviesByGenre(Genre genre) {
        return movieRepository.findByGenre(genre)
                .stream()
                .map(this::mapToResponse)
                .toList();
    }

    /**
     * Search movies by title.
     */
    @Transactional(readOnly = true)
    public List<MovieResponse> searchMovies(String title) {
        return movieRepository.findByTitleContainingIgnoreCase(title)
                .stream()
                .map(this::mapToResponse)
                .toList();
    }

    /**
     * Attach an already uploaded/encoded video to an existing movie.
     * Useful to populate {@code videoKey} / {@code hlsUrl} without running the
     * full upload + encoding pipeline.
     */
    @Transactional
    public MovieResponse attachVideo(String movieId, VideoAssetRequest request) {
        String videoKey = trimToNull(request.getVideoKey());
        String hlsUrl = trimToNull(request.getHlsUrl());

        if (videoKey == null && hlsUrl == null) {
            throw new IllegalArgumentException(
                    "At least one of videoKey or hlsUrl must be provided");
        }

        Movie movie = findMovieById(movieId);
        if (videoKey != null) {
            movie.setVideoKey(videoKey);
        }
        if (hlsUrl != null) {
            movie.setHlsUrl(hlsUrl);
        }
        movie.setVideoStatus(resolveVideoStatus(movie.getVideoKey(), movie.getHlsUrl()));

        Movie savedMovie = movieRepository.save(movie);
        log.info("Video assets attached to movie: {} status: {}",
                movieId, savedMovie.getVideoStatus());

        return mapToResponse(savedMovie);
    }

    /**
     * Called when video-service publishes a {@code video.uploaded} event.
     */
    @Transactional
    public void updateVideoKey(String movieId, String videoKey) {
        log.info("Updating videoKey for movie: {}", movieId);

        if (movieRepository.updateVideoKey(movieId, videoKey) == 0) {
            throw new MovieNotFoundException(movieId);
        }
        // Do not downgrade a movie that already finished encoding when a
        // duplicate video.uploaded event is delivered.
        movieRepository.updateVideoStatusIfNotEncoded(movieId, VideoStatus.UPLOADED);
    }

    /**
     * Called when encoding-service publishes a successful {@code video.encoded} event.
     */
    @Transactional
    public void updateHlsUrl(String movieId, String hlsUrl) {
        log.info("Updating HLS URL for movie: {}", movieId);

        if (movieRepository.updateHlsUrl(movieId, hlsUrl) == 0) {
            throw new MovieNotFoundException(movieId);
        }

        log.info("Movie {} is now ready for streaming", movieId);
    }

    /**
     * Called when encoding-service publishes a failed {@code video.encoded} event.
     */
    @Transactional
    public void updateVideoStatus(String movieId, VideoStatus status) {
        if (movieRepository.updateVideoStatus(movieId, status) == 0) {
            throw new MovieNotFoundException(movieId);
        }
    }

    private Movie findMovieById(String movieId) {
        return movieRepository.findById(movieId)
                .orElseThrow(() -> new MovieNotFoundException(movieId));
    }

    private VideoStatus resolveVideoStatus(String videoKey, String hlsUrl) {
        if (trimToNull(hlsUrl) != null) {
            return VideoStatus.READY;
        }
        if (trimToNull(videoKey) != null) {
            return VideoStatus.UPLOADED;
        }
        return VideoStatus.PENDING;
    }

    private static String trimToNull(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    private MovieResponse mapToResponse(Movie movie) {
        MovieResponse response = new MovieResponse();
        response.setId(movie.getId());
        response.setTitle(movie.getTitle());
        response.setDescription(movie.getDescription());
        response.setGenre(movie.getGenre());
        response.setDirector(movie.getDirector());
        response.setCast(movie.getCast());
        response.setReleaseYear(movie.getReleaseYear());
        response.setRating(movie.getRating());
        response.setThumbnailUrl(movie.getThumbnailUrl());
        response.setDurationMinutes(movie.getDurationMinutes());
        response.setVideoKey(movie.getVideoKey());
        response.setVideoStatus(movie.getVideoStatus());
        response.setHlsUrl(movie.getHlsUrl());
        response.setCreatedAt(movie.getCreatedAt());
        return response;
    }
}
