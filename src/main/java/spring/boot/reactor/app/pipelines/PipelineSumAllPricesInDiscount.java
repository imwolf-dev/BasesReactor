package spring.boot.reactor.app.pipelines;

import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;
import spring.boot.reactor.app.database.Database;

@Slf4j
public class PipelineSumAllPricesInDiscount {

    // sumar todos los precios de videojuegos en descuento
    public static Mono<Double> getSumAllPricesInDiscount(){

        log.info("clase PipelineSumAllPricesInDiscount - metodo getSumAllPricesInDiscount");
        
        return Database
            .getVideogamesFlux()
            .filter(vj -> vj.getIsDiscount() == true)
            .map(vj -> vj.getPrice())
            .reduce(0.0, (acumulado, precio) -> acumulado + precio)
            ;
    }

}
