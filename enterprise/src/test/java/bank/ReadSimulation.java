package bank;

import io.gatling.javaapi.core.Simulation;
import static io.gatling.javaapi.core.CoreDsl.*;
import static io.gatling.javaapi.http.HttpDsl.*;

public class ReadSimulation extends Simulation {
    public ReadSimulation() {
        var read = scenario("Reconciliation").exec(http("State").get("/api/state")
            .check(status().is(200), jsonPath("$.reconciled").is("true")));
        setUp(read.injectOpen(rampUsers(40).during(5)))
            .protocols(http.baseUrl("http://127.0.0.1:8080"))
            .assertions(global().successfulRequests().count().is(40L));
    }
}
