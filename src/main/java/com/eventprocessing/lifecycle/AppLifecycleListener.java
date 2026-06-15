package com.eventprocessing.lifecycle;

import com.eventprocessing.kafka.EventConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.servlet.ServletContextEvent;
import javax.servlet.ServletContextListener;
import javax.servlet.annotation.WebListener;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

@WebListener
public class AppLifecycleListener implements ServletContextListener {

    private static final Logger log = LoggerFactory.getLogger(AppLifecycleListener.class);

    private ExecutorService consumerThread;
    private EventConsumer consumer;

    @Override
    public void contextInitialized(ServletContextEvent sce) {
        log.info("Application starting — launching Kafka consumer");
        consumer       = new EventConsumer();
        consumerThread = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "kafka-consumer-main");
            t.setDaemon(true);
            return t;
        });
        consumerThread.submit(consumer);
    }

    @Override
    public void contextDestroyed(ServletContextEvent sce) {
        log.info("Application stopping — shutting down Kafka consumer");
        if (consumer != null) consumer.stop();
        if (consumerThread != null) {
            consumerThread.shutdown();
            try { consumerThread.awaitTermination(10, TimeUnit.SECONDS); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
    }
}
