package org.bakheet.content.dto;


import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/**
 * Request used to attach an already uploaded/encoded video to a movie.
 * At least one of the two fields must be provided.
 */
@Getter
@Setter
@NoArgsConstructor
public class VideoAssetRequest {

    // S3 key of the raw video file
    private String videoKey;

    // HLS master playlist URL
    private String hlsUrl;
}
