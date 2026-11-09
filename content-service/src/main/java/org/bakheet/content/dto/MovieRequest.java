package org.bakheet.content.dto;


import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.bakheet.content.model.Genre;

@Getter
@Setter
@NoArgsConstructor
public class MovieRequest {

    @NotBlank(message = "Title is required.")
    private String title;

    private String description;

    @NotNull(message = "Genre is required.")
    private Genre genre;

    private String director;
    private String cast;

    @Min(value = 1888, message = "Release year must be a valid year.")
    private Integer releaseYear;

    @DecimalMin(value = "0.0", message = "Rating cannot be negative.")
    @DecimalMax(value = "10.0", message = "Rating cannot be greater than 10.")
    private Double rating;

    private String thumbnailUrl;

    @Min(value = 0, message = "Duration cannot be negative.")
    private Integer durationMinutes;

    // Optional: attach an already uploaded raw video (S3 key)
    private String videoKey;

    // Optional: attach an already encoded HLS master playlist URL
    private String hlsUrl;
}
