package spring.boot.reactor.app.pipelines;

import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import spring.boot.reactor.app.database.Database;

@Slf4j
public class PipelineAllComments {

    public static Flux<String> getAllReviewsComments(){

        log.info("clase PipelineAllComments - metodo getAllReviewsComments");

        return Database.getVideogamesFlux()
                .flatMap(videogame -> Flux.fromIterable(videogame.getReviews())) // obteniendo el flujo de tipo Review
                .map(review -> review.getComment()) // convirtiendo el flujo a String
                ;
    }

}
