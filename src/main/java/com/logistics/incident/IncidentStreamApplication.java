package com.logistics.incident;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.web.client.RestClient;

@SpringBootApplication
public class IncidentStreamApplication {

    public static void main(String[] args) {
        // Ép Netty sử dụng DNS Resolver mặc định của hệ điều hành để tránh lỗi timeout
        // trên Windows
        System.setProperty("io.netty.resolver.dns.useJdk", "true");
        SpringApplication.run(IncidentStreamApplication.class, args);
    }

    @Bean
    public RestClient.Builder restClientBuilder() {
        return RestClient.builder();
    }
}
