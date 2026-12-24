package org.example;

import org.example.service.RequestProcessingService;

public class Main {
    public static void main(String[] args) {
        String mode = args.length > 0 ? args[0] : "compare";
        int requestCount = args.length > 1 ? Integer.parseInt(args[1]) : 50;
        int limit = args.length > 2 ? Integer.parseInt(args[2]) : 5;

        RequestProcessingService service = new RequestProcessingService();
        try {
            if (mode.equals("compare")) {
                service.run("sequential", requestCount, limit, false, false);
                service.run("platform", requestCount, limit, false, false);
                service.run("virtual", requestCount, limit, false, false);
            } else if (mode.equals("cache")) {
                service.run("sequential", requestCount, limit, false, true);
                service.run("sequential", requestCount, limit, true, true);
            } else if (mode.equals("cpu")) {
                service.runCpuTest(requestCount);
            } else {
                service.run(mode, requestCount, limit, false, false);
            }
        } finally {
            service.shutdown();
        }
    }
}
