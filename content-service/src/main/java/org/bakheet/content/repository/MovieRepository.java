package org.bakheet.content.repository;


import org.bakheet.content.model.Genre;
import org.bakheet.content.model.Movie;
import org.bakheet.content.model.VideoStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface MovieRepository extends JpaRepository<Movie, String> {

    List<Movie> findByGenre(Genre genre);

    List<Movie> findByTitleContainingIgnoreCase(String title);

    /**
     * Update-only query: never overwrites hlsUrl, so a concurrent
     * video.encoded update cannot be lost.
     */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update Movie m set m.videoKey = :videoKey where m.id = :movieId")
    int updateVideoKey(@Param("movieId") String movieId,
                       @Param("videoKey") String videoKey);

    /**
     * Only move to UPLOADED when the video has not already finished encoding.
     */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update Movie m set m.videoStatus = :status " +
            "where m.id = :movieId and m.hlsUrl is null")
    int updateVideoStatusIfNotEncoded(@Param("movieId") String movieId,
                                      @Param("status") VideoStatus status);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update Movie m set m.hlsUrl = :hlsUrl, " +
            "m.videoStatus = org.bakheet.content.model.VideoStatus.READY " +
            "where m.id = :movieId")
    int updateHlsUrl(@Param("movieId") String movieId,
                     @Param("hlsUrl") String hlsUrl);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update Movie m set m.videoStatus = :status where m.id = :movieId")
    int updateVideoStatus(@Param("movieId") String movieId,
                          @Param("status") VideoStatus status);
}
