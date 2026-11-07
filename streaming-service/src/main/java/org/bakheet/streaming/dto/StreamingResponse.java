package org.bakheet.streaming.dto;


import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@AllArgsConstructor
@NoArgsConstructor
public class StreamingResponse {

    private String movieId;
    private String streamingUrl;      // Presigned HLS master playlist URL
    private String quality;           // Available qualities
    private long expiresInMinutes;    // URL expiry time

}
