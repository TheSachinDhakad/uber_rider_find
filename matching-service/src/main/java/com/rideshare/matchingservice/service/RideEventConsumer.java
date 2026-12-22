
package com.rideshare.matchingservice.service;

import com.rideshare.matchingservice.event.RideRequestedEvent;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class RideEventConsumer {

    private final MatchingService matchingService;

    @KafkaListener(
            topics = "ride.requested",
            groupId = "matching-service-group"
    )
    public void consumeRideRequestedEvent(RideRequestedEvent event) {

        log.info("========== RIDE REQUEST RECEIVED ==========");
        log.info("Ride ID: {}", event.getRideId());
        log.info("Rider ID: {}", event.getRiderId());
        log.info("Pickup: {}, {}",
                event.getPickupLatitude(),
                event.getPickupLongitude());

        try {

            matchingService.matchDriverForRide(event);

            log.info("Ride matching process completed for rideId={}",
                    event.getRideId());

        } catch (Exception e) {

            log.error("Error processing rideId={}",
                    event.getRideId(), e);

            throw e;
        }
    }
}
