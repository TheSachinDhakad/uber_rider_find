package com.rideshare.locationservice.service;

import com.rideshare.locationservice.dto.DriverLocationRequest;

import com.rideshare.locationservice.dto.NearByDriverResponse;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.geo.*;
import org.springframework.data.redis.connection.RedisCommands;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;

@Service
@Slf4j
@RequiredArgsConstructor
public class LocationService {

    private final RedisTemplate<String, String> redisTemplate;
    private static final String DRIVER_LOCATION_KEY = "driver_locations";
    public void updateDriverLocation(DriverLocationRequest driverLocationRequest) {
        // Implement the logic to update driver location in Redis
        log.info("Updating driver location: {}", driverLocationRequest);

        Point point = new Point(
                driverLocationRequest.getLongitude(),
                driverLocationRequest.getLatitude()
        );

        redisTemplate.opsForGeo().add(
                DRIVER_LOCATION_KEY,
                point,
                driverLocationRequest.getDriverId());

        log.info("Driver location updated successfully for driverId: {}", driverLocationRequest.getDriverId());
    }

    public List<NearByDriverResponse> findNearbyDrivers(double latitude, double longitude, double radiusInKM) {
        // Implement the logic to retrieve nearby drivers from Redis
        log.info("Fetching nearby drivers for location: ({}, {}) with radius: {} km", latitude, longitude, radiusInKM);

        Circle searchArea = new Circle(
                new Point(longitude, latitude),
                new Distance(radiusInKM , Metrics.KILOMETERS));

        GeoResults<RedisGeoCommands.GeoLocation<String>> results =
            redisTemplate.opsForGeo().radius(DRIVER_LOCATION_KEY, searchArea,
                    RedisGeoCommands.GeoRadiusCommandArgs.newGeoRadiusArgs()
                            .includeCoordinates()
                            .includeDistance()
                            .sortAscending()
                            .limit(10)

            );
        List<NearByDriverResponse> nearByDriverResponses = new ArrayList<>();

        if(results != null){
            results.getContent().forEach(result ->
            {
                RedisGeoCommands.GeoLocation<String> location =
                        result.getContent();

                nearByDriverResponses.add(new NearByDriverResponse(
                        location.getName(),
                        location.getPoint().getY(),
                        location.getPoint().getX(),
                        result.getDistance().getValue()
                ));
            });
        }

        log.info("Found {} drivers nearby" , nearByDriverResponses.size());
        return nearByDriverResponses;

    }

    public void removeDriver(String driverId){
        log.info("Removing Driver{driverId={}}", driverId);
        redisTemplate.opsForGeo().remove(DRIVER_LOCATION_KEY , driverId);
    }
}
