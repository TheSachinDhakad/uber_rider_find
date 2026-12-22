//package com.rideshare.matchingservice.service;
//
//
//import com.rideshare.matchingservice.client.LocationServiceClient;
//import com.rideshare.matchingservice.dto.NearByDriverResponse;
//import com.rideshare.matchingservice.event.RideMatchedEvent;
//import com.rideshare.matchingservice.event.RideRequestedEvent;
//import lombok.RequiredArgsConstructor;
//import lombok.extern.slf4j.Slf4j;
//import org.springframework.kafka.core.KafkaTemplate;
//import org.springframework.stereotype.Service;
//
//import javax.swing.*;
//import java.util.Comparator;
//import java.util.List;
//import java.util.Optional;
//
//@Service
//@Slf4j
//@RequiredArgsConstructor
//public class MatchingService {
//
//    private final LocationServiceClient locationServiceClient;
//
//    private final KafkaTemplate<String, RideMatchedEvent> kafkaTemplate;
//    private static final String RIDE_MATCHED_TOPIC = "ride.matched";
//    private  static final double DEFAULT_RADIUS = 5.0;
//
//
//    public void matchDriverForRide(RideRequestedEvent event){
//
//        List<NearByDriverResponse> nearByDrivers =
//                locationServiceClient.getNearbyDrivers(
//                        event.getPickupLatitude(),
//                        event.getPickupLongitude(),
//                        DEFAULT_RADIUS
//                );
//
//        if(nearByDrivers.isEmpty()){
//            log.info("No nearby drivers found for ride request: {}", event.getRideId());
//            return;
//        }
//
//        Optional<NearByDriverResponse> bestDriver = findBestDriver(nearByDrivers);
//
//        if(bestDriver.isEmpty()){
//            log.info("No suitable driver found for ride request: {}", event.getRideId());
//            return;
//        }
//
//        NearByDriverResponse assignedDriver = bestDriver.get();
//
//        RideMatchedEvent matchedEvent = new RideMatchedEvent(
//
//                event.getRideId(),
//                event.getRiderId(),
//                assignedDriver.getDriverId(),
//                assignedDriver.getLatitude(),
//                assignedDriver.getLongitude(),
//                assignedDriver.getDistenceInKm()
//
//        );
//        kafkaTemplate.send(RIDE_MATCHED_TOPIC,event.getRideId(), matchedEvent);
//
//        log.info("Ride matched event sent for rideId: {} with driverId: {}", event.getRideId(), assignedDriver.getDriverId());
//
//    }
//
//    private Optional<NearByDriverResponse> findBestDriver(List<NearByDriverResponse> drivers) {
//        double distanceWeight = 0.7;
//        double ratingWeight = 0.3;
//
//        return drivers.stream()
//                .max(Comparator.comparingDouble(
//                        diver -> {
//                            double distanceScore = 1 / (diver.getDistenceInKm() + 0.1);
//                            double simulatedRating = 4.0 + Math.random();
//
//                            return (distanceWeight * distanceScore) + (ratingWeight * simulatedRating);
//                        }
//                ));
//
//    }
//
//
//}



package com.rideshare.matchingservice.service;

import com.rideshare.matchingservice.client.LocationServiceClient;
import com.rideshare.matchingservice.dto.NearByDriverResponse;
import com.rideshare.matchingservice.event.RideMatchedEvent;
import com.rideshare.matchingservice.event.RideRequestedEvent;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;

@Service
@Slf4j
@RequiredArgsConstructor
public class MatchingService {

    private final LocationServiceClient locationServiceClient;

    private final KafkaTemplate<String, RideMatchedEvent> kafkaTemplate;

    private static final String RIDE_MATCHED_TOPIC = "ride.matched";

    private static final double DEFAULT_RADIUS = 5.0;

    public void matchDriverForRide(RideRequestedEvent event) {

        log.info("Processing ride request. rideId={}, riderId={}",
                event.getRideId(), event.getRiderId());

        try {

            // Find drivers near PICKUP location
            List<NearByDriverResponse> nearbyDrivers =
                    locationServiceClient.getNearbyDrivers(
                            event.getPickupLatitude(),
                            event.getPickupLongitude(),
                            DEFAULT_RADIUS
                    );

            if (nearbyDrivers == null || nearbyDrivers.isEmpty()) {

                log.warn("No nearby drivers found for rideId={}",
                        event.getRideId());

                return;
            }

            log.info("Found {} nearby drivers for rideId={}",
                    nearbyDrivers.size(), event.getRideId());

            Optional<NearByDriverResponse> bestDriver =
                    findBestDriver(nearbyDrivers);

            if (bestDriver.isEmpty()) {

                log.warn("No suitable driver found for rideId={}",
                        event.getRideId());

                return;
            }

            NearByDriverResponse assignedDriver = bestDriver.get();

            // IMPORTANT: rideId must come before riderId
            RideMatchedEvent matchedEvent = new RideMatchedEvent(
                    event.getRideId(),
                    event.getRiderId(),
                    assignedDriver.getDriverId(),
                    assignedDriver.getLatitude(),
                    assignedDriver.getLongitude(),
                    assignedDriver.getDistenceInKm()
            );

            // Publish matched event
            kafkaTemplate.send(
                    RIDE_MATCHED_TOPIC,
                    event.getRideId(),
                    matchedEvent
            ).whenComplete((result, exception) -> {

                if (exception != null) {

                    log.error("Failed to publish ride.matched event. rideId={}",
                            event.getRideId(), exception);

                } else {

                    log.info(
                            "Ride matched event published successfully. rideId={}, driverId={}, partition={}",
                            event.getRideId(),
                            assignedDriver.getDriverId(),
                            result.getRecordMetadata().partition()
                    );
                }
            });

        } catch (Exception e) {

            log.error("Driver matching failed for rideId={}",
                    event.getRideId(), e);

            throw new RuntimeException("Driver matching failed", e);
        }
    }

    private Optional<NearByDriverResponse> findBestDriver(
            List<NearByDriverResponse> drivers) {

        return drivers.stream()
                .filter(driver -> driver.getDriverId() != null)
                .filter(driver -> driver.getDistenceInKm() >= 0)
                .min(Comparator.comparingDouble(
                        NearByDriverResponse::getDistenceInKm
                ));
    }
}
