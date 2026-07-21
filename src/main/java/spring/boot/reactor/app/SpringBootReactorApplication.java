package spring.boot.reactor.app;

import java.time.Duration;

import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import spring.boot.reactor.app.error_handler.FallbackService;
import spring.boot.reactor.app.error_handler.HandlerDisabledVideogame;
import spring.boot.reactor.app.pipelines.PipelineAllComments;
import spring.boot.reactor.app.pipelines.PipelineSumAllPricesInDiscount;
import spring.boot.reactor.app.pipelines.PipelineTopSelling;

@SpringBootApplication
@Slf4j
public class SpringBootReactorApplication implements CommandLineRunner{

	public static void main(String[] args) {

		// para correr los metodos basicos de esta clase 
		//SpringApplication.run(SpringBootReactorApplication.class, args);

		// ejecutando los pipelines
		//PipelineTopSelling.getTopSellingVideogames().subscribe(v -> log.info(v));

		log.info("------------------------------------------------------");
		//PipelineSumAllPricesInDiscount.getSumAllPricesInDiscount().subscribe(v -> log.info(v.toString()));

		log.info("------------------------------------------------------");
		//PipelineAllComments.getAllReviewsComments().subscribe(System.out::println); // forma simplificada haciendo uso REFERENCIA A METODO

		log.info("------------------------------------------------------");
		//HandlerDisabledVideogame.handleDisabledVideogamesDefault().subscribe(vg -> log.info(vg.toString()));

		log.info("------------------------------------------------------");
		FallbackService.callFallback().subscribe(vg -> log.info(vg.toString()));
	}


	@Override
	public void run(String... args) throws Exception {
		log.info("La aplicacion ha iniciado.");

		ejmCombinando2FlujosConMerge();
		ejmCombinando2FlujosConConcat();
	}	



	public void ejmMono() throws Exception {
		log.info("metodo ejmMono");

		// Publisher, quien emite los datos
		Mono<String> mono = Mono.just("Hola pto")
							.doOnNext(valor -> log.info("doOnNext: " + valor))
							.doOnSuccess(valor -> log.info("doOnSuccess: " + valor))
							.doOnError(error -> log.info("doOnError: " + error.getMessage()));

		mono.subscribe(
			data -> log.info("recibiendo data: " + data),
			err -> log.error("error: " + err.getMessage()),
			() -> log.info("Se completo con exito!")
		);


		// en este caso si se puede hacer de corrido ya que NO se esta almacenando en una variable Mono
		Mono.just("Hola")
    	.doOnNext(valor -> log.info("Valor: {}", valor))
    	.subscribe(); // Aquí imprime "Hola"

		// subscribe tiene 3 parametros:
		// 1. el primer parametro es un Consumer que se ejecuta cuando se emite un elemento del flujo - onNext
		// 2. el segundo parametro es un Consumer que se ejecuta cuando se produce un error en el flujo - onError
		// 3. el tercer parametro es un Runnable que se ejecuta cuando se completa el flujo - onComplete
	}


	public void ejmFlux() throws Exception {
		log.info("metodo ejmFlux");

		// Publisher, quien emite los datos
		Flux<String> flux = Flux.just("Java", "Spring", "Reactor")
							.doOnNext(valor -> log.info("doOnNext: " + valor))
							.doOnComplete(() -> log.info("doOnComplete Success")) // doOnComplete solo se ejecuta una vez
							.doOnError(error -> log.info("doOnError: " + error.getMessage()));

		flux.subscribe(
			data -> log.info("recibiendo data: " + data),
			err -> log.error("error: " + err.getMessage()),
			() -> log.info("Se completo con exito!")
		);


		// en este caso si se puede hacer de corrido ya que NO se esta almacenando en una variable Mono
		Mono.just("Hola")
    	.doOnNext(valor -> log.info("Valor: {}", valor))
    	.subscribe(); // Aquí imprime "Hola"

		// subscribe tiene 3 parametros:
		// 1. el primer parametro es un Consumer que se ejecuta cuando se emite un elemento del flujo - onNext
		// 2. el segundo parametro es un Consumer que se ejecuta cuando se produce un error en el flujo - onError
		// 3. el tercer parametro es un Runnable que se ejecuta cuando se completa el flujo - onComplete
	}


	public void ejmCombinando2FlujosConFlatMap(){
		log.info("metodo ejmCombinando2FlujosConFlatMap");

		Flux<String> fluxA = Flux.just("1", "2");
		Flux<String> fluxB = Flux.just("A", "B", "C");

		// combinando los 2 flujos en unos solo con FlatMap
		Flux<String> combinadoFlux = fluxA.flatMap(
									strA -> fluxB.map(strB -> strA + "-" + strB)
									);
		
		combinadoFlux
			.map(str -> str.toLowerCase())
			.doOnNext(print -> log.info(print))
			.subscribe();		
			
		// otra forma de combinar con MERGE
		Flux<String> fluxC = Flux.just("1", "2", "3").delayElements(Duration.ofMillis(100));
		Flux<String> fluxD = Flux.just("A", "B", "C").delayElements(Duration.ofMillis(50));

		Flux<String> mergeFlux = Flux.merge(fluxC, fluxD);
		Flux<String> concatFlux = Flux.concat(fluxD, fluxC);

		mergeFlux
		    .doOnNext(str -> log.info(str))
			.blockLast(); // para que no se cierre la ejecucion
		
		log.info("");
		concatFlux
		    .doOnNext(str -> log.info(str))
			.blockLast(); // para que no se cierre la ejecucion


	}


	public void ejmCombinando2FlujosConMerge(){
		log.info("metodo ejmCombinando2FlujosConMerge");

		// otra forma de combinar con MERGE
		Flux<String> fluxC = Flux.just("1", "2", "3").delayElements(Duration.ofMillis(100));
		Flux<String> fluxD = Flux.just("A", "B", "C").delayElements(Duration.ofMillis(50));

		Flux<String> mergeFlux = Flux.merge(fluxC, fluxD);

		mergeFlux
		    .doOnNext(str -> log.info(str))
			.blockLast(); // para que no se cierre la ejecucion
	}


	public void ejmCombinando2FlujosConConcat(){
		log.info("metodo ejmCombinando2FlujosConConcat");

		// otra forma de combinar con MERGE
		Flux<String> fluxC = Flux.just("1", "2", "3").delayElements(Duration.ofMillis(100));
		Flux<String> fluxD = Flux.just("A", "B", "C").delayElements(Duration.ofMillis(50));

		Flux<String> concatFlux = Flux.concat(fluxD, fluxC);

		concatFlux
		    .doOnNext(str -> log.info(str))
			.blockLast(); // para que no se cierre la ejecucion


	}

}
