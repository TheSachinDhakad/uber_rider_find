//package com.rideshare.rideservice.service;
//
//import com.rideshare.rideservice.dto.RideRequest;
//import com.rideshare.rideservice.dto.RideResponse;
//import com.rideshare.rideservice.event.RideRequestedEvent;
//import com.rideshare.rideservice.model.Ride;
//import com.rideshare.rideservice.model.RideStatus;
//import com.rideshare.rideservice.repository.RideRepository;
//import lombok.RequiredArgsConstructor;
//import lombok.extern.slf4j.Slf4j;
//import org.springframework.kafka.core.KafkaTemplate;
//import org.springframework.stereotype.Service;
//
//import java.time.LocalDateTime;
//import java.util.List;
//import java.util.stream.Collectors;
//
//@Service
//@Slf4j
//@RequiredArgsConstructor
//public class RideService {
//
//    private final RideRepository repository;
//    private final KafkaTemplate<String , RideRequestedEvent> kafkaTemplate;
//
//    private static final String RIDE_REQUEST_TOPIC = "ride.requested";
//
//    public RideResponse requestRide(RideRequest request){
//        Ride ride = new Ride();
//
//        ride.setRiderId(request.getRiderId());
//        ride.setPickupLatitude(request.getPickupLatitude());
//        ride.setPickupLongitude(request.getPickupLongitude());
//        ride.setPickupAddress(request.getPickupAddress());
//        ride.setDropLatitude(request.getDropLatitude());
//        ride.setDropLongitude(request.getDropLongitude());
//        ride.setDropAddress(request.getDropAddress());
//        ride.setStatus(RideStatus.REQUESTED);
//        ride.setEstimatedFare(calculateEstimateFare(request));
//
//
//        Ride saveRide = repository.save(ride);
//
//        RideRequestedEvent event = new RideRequestedEvent(
//                saveRide.getId(),
//                saveRide.getRiderId(),
//                saveRide.getPickupLatitude(),
//                saveRide.getPickupLongitude(),
//                saveRide.getPickupAddress(),
//                saveRide.getDropLatitude(),
//                saveRide.getDropLongitude(),
//                saveRide.getDropAddress()
//        );
//        kafkaTemplate.send(RIDE_REQUEST_TOPIC ,saveRide.getId(), event);
//
//        log.info("Ride requested event publish to kafka : {} " , saveRide.getId());
//        saveRide.setStatus(RideStatus.MATCHING);
//        repository.save(saveRide);
//
//        return mapToResponse(saveRide);
//    }
//
//    public void updateRideWithDriver(String rideId , String driverId){
//        Ride  ride = repository.findById(rideId)
//                .orElseThrow(()-> new RuntimeException("Ride Not Found"));
//
//        ride.setDriverId(driverId);
//        ride.setStatus(RideStatus.ACCEPTED);
//        repository.save(ride);
//    }
//
//    public RideResponse startRide(String rideId){
//        Ride ride = repository.findById(rideId)
//                .orElseThrow(()-> new RuntimeException("Ride not found"));
//
//        if(ride.getStatus() != RideStatus.ACCEPTED){
//            throw new RuntimeException("Ride can not be started . current status : "+ ride.getStatus());
//        }
//        ride.setStatus(RideStatus.RIDE_STARTED);
//        ride.setStartedAt(LocalDateTime.now());
//        repository.save(ride);
//
//        return mapToResponse(ride);
//    }
//    public RideResponse completeRide(String rideId){
//        Ride ride = repository.findById(rideId)
//                .orElseThrow(()-> new RuntimeException("Ride not found"));
//
//        if(ride.getStatus() != RideStatus.RIDE_STARTED){
//            throw new RuntimeException("Ride can not be complete . current status : "+ ride.getStatus());
//        }
//        ride.setStatus(RideStatus.COMPLETED);
//        ride.setCompletedAt(LocalDateTime.now());
//        ride.setActualFare(ride.getEstimatedFare());
//        repository.save(ride);
//
//        return mapToResponse(ride);
//    }
//
//    public RideResponse cancelRide(String rideId){
//        Ride ride = repository.findById(rideId)
//                .orElseThrow(()-> new RuntimeException("Ride not found"));
//
//        ride.setStatus(RideStatus.CANCELLED);
//        repository.save(ride);
//        return mapToResponse(ride);
//    }
//
//    public RideResponse getRideByID(String rideId){
//        Ride ride = repository.findById(rideId)
//                .orElseThrow(()-> new RuntimeException("Ride not found"));
//        return mapToResponse(ride);
//    }
//
//    public  List<RideResponse> getRidesByRider(String riderId){
//        return repository.findByRiderIdOrderByCreatedAtDesc(riderId)
//                .stream().map(this::mapToResponse)
//                .collect(Collectors.toList());
//    }
//
//    private double calculateEstimateFare(RideRequest rideRequest){
//        double lat1 = Math.toRadians(rideRequest.getPickupLatitude());
//        double lat2 = Math.toRadians(rideRequest.getDropLatitude());
//
//        double long1 = Math.toRadians(rideRequest.getDropLatitude());
//        double long2 = Math.toRadians(rideRequest.getDropLongitude());
//
//        double dlat = lat2 - lat1;
//        double dlong = long2 - long1;
//
//        double a = Math.pow(Math.sin(dlat / 2),2)
//                + Math.cos(lat1) * Math.cos(lat2)
//                * Math.pow(Math.sin(dlong / 2) , 2);
//
//        double c  = 2 * Math.asin(Math.sqrt(a));
//        double distanceKm = 6371 * c;
//        double fare = 50 + (distanceKm * 12);
//        return Math.round(fare * 100.0) / 100.0;
//    }
//
//
//    private RideResponse mapToResponse(Ride ride){
//        RideResponse rideResponse = new RideResponse();
//        rideResponse.setId(ride.getId());
//        rideResponse.setRiderId(rideResponse.getRiderId());
//        rideResponse.setDriverId(ride.getDriverId());
//        rideResponse.setPickupLatitude(ride.getPickupLatitude());
//        rideResponse.setPickupLongitude(ride.getPickupLongitude());
//        rideResponse.setPickupAddress(ride.getPickupAddress());
//        rideResponse.setDropLatitude(ride.getDropLatitude());
//        rideResponse.setDropLongitude(ride.getDropLongitude());
//        rideResponse.setDropAddress(ride.getDropAddress());
//        rideResponse.setStatus(ride.getStatus());
//        rideResponse.setEstimatedFare(ride.getEstimatedFare());
//        rideResponse.setActualFare(ride.getActualFare());
//        rideResponse.setCreatedAt(ride.getCreatedAt());
//        rideResponse.setStartedAt(ride.getStartedAt());
//        rideResponse.setCompletedAt(ride.getCompletedAt());
//        return rideResponse;
//
//
//    }
//}




package com.rideshare.rideservice.service;

import com.rideshare.rideservice.dto.RideRequest;
import com.rideshare.rideservice.dto.RideResponse;
import com.rideshare.rideservice.event.RideRequestedEvent;
import com.rideshare.rideservice.model.Ride;
import com.rideshare.rideservice.model.RideStatus;
import com.rideshare.rideservice.repository.RideRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.List;

@Service
@Slf4j
@RequiredArgsConstructor
public class RideService {

    private final RideRepository repository;

    private final KafkaTemplate<String, RideRequestedEvent> kafkaTemplate;

    private static final String RIDE_REQUEST_TOPIC = "ride.requested";

    // Create a new ride
    public RideResponse requestRide(RideRequest request) {

        Ride ride = new Ride();

        ride.setRiderId(request.getRiderId());

        ride.setPickupLatitude(request.getPickupLatitude());
        ride.setPickupLongitude(request.getPickupLongitude());
        ride.setPickupAddress(request.getPickupAddress());

        ride.setDropLatitude(request.getDropLatitude());
        ride.setDropLongitude(request.getDropLongitude());
        ride.setDropAddress(request.getDropAddress());

        ride.setStatus(RideStatus.REQUESTED);

        ride.setEstimatedFare(calculateEstimateFare(request));

        // Save ride in database
        Ride savedRide = repository.save(ride);

        // Create Kafka event
        RideRequestedEvent event = new RideRequestedEvent(
                savedRide.getId(),
                savedRide.getRiderId(),
                savedRide.getPickupLatitude(),
                savedRide.getPickupLongitude(),
                savedRide.getPickupAddress(),
                savedRide.getDropLatitude(),
                savedRide.getDropLongitude(),
                savedRide.getDropAddress()
        );

        // Publish event to Kafka
        try {
            kafkaTemplate.send(
                    RIDE_REQUEST_TOPIC,
                    savedRide.getId(),
                    event
            ).whenComplete((result, exception) -> {

                if (exception != null) {
                    log.error(
                            "Failed to publish ride event. Ride ID: {}",
                            savedRide.getId(),
                            exception
                    );
                } else {
                    log.info(
                            "Ride event published successfully. Ride ID: {}, Partition: {}",
                            savedRide.getId(),
                            result.getRecordMetadata().partition()
                    );
                }
            });

        } catch (Exception exception) {

            log.error(
                    "Kafka producer failed for ride ID: {}",
                    savedRide.getId(),
                    exception
            );

            throw new RuntimeException(
                    "Failed to publish ride request event",
                    exception
            );
        }

        // Update ride status
        savedRide.setStatus(RideStatus.MATCHING);

        repository.save(savedRide);

        return mapToResponse(savedRide);
    }

    // Assign driver to ride
    public void updateRideWithDriver(String rideId, String driverId) {

        Ride ride = repository.findById(rideId)
                .orElseThrow(() ->
                        new RuntimeException("Ride not found: " + rideId));

        ride.setDriverId(driverId);

        ride.setStatus(RideStatus.ACCEPTED);

        repository.save(ride);

        log.info("Driver {} assigned to ride {}", driverId, rideId);
    }

    // Start ride
    public RideResponse startRide(String rideId) {

        Ride ride = repository.findById(rideId)
                .orElseThrow(() ->
                        new RuntimeException("Ride not found: " + rideId));

        if (ride.getStatus() != RideStatus.ACCEPTED) {
            throw new RuntimeException(
                    "Ride cannot be started. Current status: "
                            + ride.getStatus()
            );
        }

        ride.setStatus(RideStatus.RIDE_STARTED);

        ride.setStartedAt(LocalDateTime.now());

        repository.save(ride);

        return mapToResponse(ride);
    }

    // Complete ride
    public RideResponse completeRide(String rideId) {

        Ride ride = repository.findById(rideId)
                .orElseThrow(() ->
                        new RuntimeException("Ride not found: " + rideId));

        if (ride.getStatus() != RideStatus.RIDE_STARTED) {
            throw new RuntimeException(
                    "Ride cannot be completed. Current status: "
                            + ride.getStatus()
            );
        }

        ride.setStatus(RideStatus.COMPLETED);

        ride.setCompletedAt(LocalDateTime.now());

        ride.setActualFare(ride.getEstimatedFare());

        repository.save(ride);

        return mapToResponse(ride);
    }

    // Cancel ride
    public RideResponse cancelRide(String rideId) {

        Ride ride = repository.findById(rideId)
                .orElseThrow(() ->
                        new RuntimeException("Ride not found: " + rideId));

        if (ride.getStatus() == RideStatus.COMPLETED ||
                ride.getStatus() == RideStatus.CANCELLED) {

            throw new RuntimeException(
                    "Cannot cancel ride. Current status: " + ride.getStatus()
            );
        }

        ride.setStatus(RideStatus.CANCELLED);

        repository.save(ride);

        return mapToResponse(ride);
    }

    // Get ride by ID
    public RideResponse getRideByID(String rideId) {

        Ride ride = repository.findById(rideId)
                .orElseThrow(() ->
                        new RuntimeException("Ride not found: " + rideId));

        return mapToResponse(ride);
    }

    // Get rides by rider
    public List<RideResponse> getRidesByRider(String riderId) {

        return repository.findByRiderIdOrderByCreatedAtDesc(riderId)
                .stream()
                .map(this::mapToResponse)
                .toList();
    }

    // Calculate estimated fare using Haversine formula
    private double calculateEstimateFare(RideRequest request) {

        double lat1 = Math.toRadians(request.getPickupLatitude());
        double lat2 = Math.toRadians(request.getDropLatitude());

        double lon1 = Math.toRadians(request.getPickupLongitude());
        double lon2 = Math.toRadians(request.getDropLongitude());

        double dlat = lat2 - lat1;
        double dlon = lon2 - lon1;

        double a =
                Math.pow(Math.sin(dlat / 2), 2)
                        + Math.cos(lat1)
                        * Math.cos(lat2)
                        * Math.pow(Math.sin(dlon / 2), 2);

        // Protect against floating-point rounding errors
        a = Math.max(0.0, Math.min(1.0, a));

        double c = 2 * Math.asin(Math.sqrt(a));

        double distanceKm = 6371 * c;

        double fare = 50 + (distanceKm * 12);

        return Math.round(fare * 100.0) / 100.0;
    }

    // Convert Ride entity to response DTO
    private RideResponse mapToResponse(Ride ride) {

        RideResponse response = new RideResponse();

        response.setId(ride.getId());

        response.setRiderId(ride.getRiderId());
        response.setDriverId(ride.getDriverId());

        response.setPickupLatitude(ride.getPickupLatitude());
        response.setPickupLongitude(ride.getPickupLongitude());
        response.setPickupAddress(ride.getPickupAddress());

        response.setDropLatitude(ride.getDropLatitude());
        response.setDropLongitude(ride.getDropLongitude());
        response.setDropAddress(ride.getDropAddress());

        response.setStatus(ride.getStatus());

        response.setEstimatedFare(ride.getEstimatedFare());
        response.setActualFare(ride.getActualFare());

        response.setCreatedAt(ride.getCreatedAt());
        response.setStartedAt(ride.getStartedAt());
        response.setCompletedAt(ride.getCompletedAt());

        return response;
    }
}
