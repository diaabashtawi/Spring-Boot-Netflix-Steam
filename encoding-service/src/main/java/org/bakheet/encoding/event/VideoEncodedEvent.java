package org.bakheet.encoding.event;


import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@AllArgsConstructor
@NoArgsConstructor
public class VideoEncodedEvent {

    private String movieId;

    // Master playlist URL for streaming
    private String hlsUrl;

    // S3 key of master.m3u8
    private String masterPlaylistKey;
    private boolean success;

    // If encoding failed
    private String errorMessage;

}
