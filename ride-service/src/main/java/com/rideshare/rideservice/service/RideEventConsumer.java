//package com.rideshare.rideservice.service;
//
//import com.rideshare.rideservice.event.RideMatchedEvent;
//import lombok.RequiredArgsConstructor;
//import lombok.extern.slf4j.Slf4j;
//import org.springframework.kafka.annotation.KafkaListener;
//import org.springframework.stereotype.Service;
//
//@Service
//@Slf4j
//@RequiredArgsConstructor
//public class RideEventConsumer {
//
//    private final RideService rideService;
//
//    @KafkaListener(
//            topics = "ride.matched",
//            groupId = "ride-service-group"
//    )
//    public void consumeRideMatchedEvent(RideMatchedEvent event){
//        rideService.updateRideWithDriver(
//                event.getRideId(),
//                event.getDriverId()
//        );
//    }
//}


package com.rideshare.rideservice.service;

import com.rideshare.rideservice.event.RideMatchedEvent;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
@Slf4j
@RequiredArgsConstructor
public class RideEventConsumer {

    private final RideService rideService;

    @KafkaListener(
            topics = "ride.matched",
            groupId = "ride-service-group"
    )
    public void consumeRideMatchedEvent(RideMatchedEvent event) {

        log.info("========== RIDE MATCHED EVENT RECEIVED ==========");

        log.info("Ride ID: {}", event.getRideId());
        log.info("Rider ID: {}", event.getRiderId());
        log.info("Driver ID: {}", event.getDriverId());

        if (event.getRideId() == null || event.getDriverId() == null) {
            log.error("Invalid RideMatchedEvent received: {}", event);
            throw new IllegalArgumentException(
                    "Ride ID and Driver ID cannot be null"
            );
        }

        try {

            rideService.updateRideWithDriver(
                    event.getRideId(),
                    event.getDriverId()
            );

            log.info(
                    "Successfully assigned driver {} to ride {}",
                    event.getDriverId(),
                    event.getRideId()
            );

        } catch (Exception exception) {

            log.error(
                    "Failed to update ride {} with driver {}",
                    event.getRideId(),
                    event.getDriverId(),
                    exception
            );

            throw exception;
        }
    }
}

