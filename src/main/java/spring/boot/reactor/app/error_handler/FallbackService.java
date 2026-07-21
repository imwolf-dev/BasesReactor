package spring.boot.reactor.app.error_handler;

import javax.xml.crypto.Data;

import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import spring.boot.reactor.app.database.Database;
import spring.boot.reactor.app.models.Console;
import spring.boot.reactor.app.models.Videogame;

@Slf4j
public class FallbackService {

    public static Flux<Videogame> callFallback(){

        // CONCLUSION: ONERRORRETURN devuelve datos DEFAULT para manejar el error
        return Database.getVideogamesFlux()
            .handle((vg, sink) -> {

                if(Console.DISABLED == vg.getConsole()){
                    sink.error(new RuntimeException("Videogame disabled ps"));
                    return;
                }

                sink.next(vg);
            })
            .retry(3) // veces que se reintentara tras la falla
            // manejando el error
            .onErrorResume(error -> {
                log.error("error en bd");

                // rspsta en caso no pase el error
                return Database.fluxFallback;
            })
            .repeat(1) // repite cantidad de veces que se ejecutara el flujo
            // casteando la clase porque error lo toma como Object
            .cast(Videogame.class);
    }

}
