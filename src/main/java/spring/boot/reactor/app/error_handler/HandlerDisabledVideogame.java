package spring.boot.reactor.app.error_handler;

import java.util.List;

import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import spring.boot.reactor.app.database.Database;
import spring.boot.reactor.app.models.Console;
import spring.boot.reactor.app.models.Videogame;

@Slf4j
public class HandlerDisabledVideogame {

    private static final Videogame DEFAULT_VIDEOGAME = 
        Videogame.builder()
            .name("Default")
            .price(0.0)
            .console(Console.ALL)
            .reviews(List.of())
            .officialWebsite("https://www.default.com")
            .isDiscount(true)
            .totalSold(0)
            .build();

    public static Flux<Videogame> handleDisabledVideogames(){

        // CONCLUSION: ONERRORRESUME puede consultar otros datos para manejar el error
        return Database.getVideogamesFlux()
            .handle((vg, sink) -> {

                if(Console.DISABLED == vg.getConsole()){
                    sink.error(new RuntimeException("Videogame disabled ps"));
                    return;
                }

                sink.next(vg);
            })
            // manejando el error
            .onErrorResume(error -> {
                log.error("error encontrado: " + error.getMessage());

                // el incoveniente de hacer esto es que el flux no continua con los demas datos dsps del error
                //return Database.fluxAssasinsDefault;

                // para mostrar los datos dsps del error, como se va a volver a ejecutar el flux van a haber duplicados es por ello que al final hay un DISTINCT
                return Flux.merge(
                    Database.getVideogamesFlux(),
                    Database.fluxAssasinsDefault
                );
            }
                
            )
            // casteando la clase porque error lo toma como Object
            .cast(Videogame.class)
            .distinct(vg -> vg.getName());
    }


    public static Flux<Videogame> handleDisabledVideogamesDefault(){

        // CONCLUSION: ONERRORRETURN devuelve datos DEFAULT para manejar el error
        return Database.getVideogamesFlux()
            .handle((vg, sink) -> {

                if(Console.DISABLED == vg.getConsole()){
                    sink.error(new RuntimeException("Videogame disabled ps"));
                    return;
                }

                sink.next(vg);
            })
            // manejando el error
            .onErrorReturn(DEFAULT_VIDEOGAME)
            // casteando la clase porque error lo toma como Object
            .cast(Videogame.class)
            .distinct(vg -> vg.getName());
    }
}
