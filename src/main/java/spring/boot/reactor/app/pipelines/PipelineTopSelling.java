package spring.boot.reactor.app.pipelines;

import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import spring.boot.reactor.app.database.Database;

@Slf4j
public class PipelineTopSelling {

    // return nombres de videojuegos con ventas > 80
    public static Flux<String> getTopSellingVideogames(){
        
        log.info("clase PipelineTopSelling - metodo getTopSellingVideogames");
        
        return Database
            .getVideogamesFlux()
            .filter(videogame -> videogame.getTotalSold() > 80)
            .map(videogame -> videogame.getName());
    }

}
