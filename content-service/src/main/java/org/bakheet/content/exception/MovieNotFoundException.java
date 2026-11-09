package org.bakheet.content.exception;


/**
 * Thrown when a requested movie does not exist in the catalog.
 */
public class MovieNotFoundException extends RuntimeException {

    public MovieNotFoundException(String movieId) {
        super("Movie not found: " + movieId);
    }
}
