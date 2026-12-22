
# Uber Microservices – Ride Booking System

A backend ride-booking application inspired by Uber, built using Java 21, Spring Boot, MySQL, Apache Kafka, and microservices architecture.

## 1. Project Overview

This project implements a ride-booking system using three independent microservices:

1. **Ride Service** – Manages ride requests and ride lifecycle.
2. **Matching Service** – Finds nearby drivers and assigns drivers to rides.
3. **Location Service** – Manages driver locations and provides nearby-driver search.

Apache Kafka is used for asynchronous communication between Ride Service and Matching Service.

## 2. Architecture

```text
                  Rider / Client
                       |
                       v
                +---------------+
                |  Ride Service |
                |   Port 8083   |
                +---------------+
                       |
                       | ride.requested
                       v
                +---------------+
                | Apache Kafka  |
                +---------------+
                       |
                       v
              +-------------------+
              | Matching Service  |
              |    Port 8084      |
              +-------------------+
                       |
                       | REST API
                       v
              +-------------------+
              | Location Service  |
              |    Port 8082      |
              +-------------------+
                       |
                       v
                 Driver Locations

              Matching Service
                       |
                       | ride.matched
                       v
                +---------------+
                | Apache Kafka  |
                +---------------+
                       |
                       v
                +---------------+
                |  Ride Service |
                +---------------+
                       |
                       v
                Update Driver ID
                Status = ACCEPTED
```

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Java 21 | Programming language |
| Spring Boot | Backend framework |
| Spring Web | REST API development |
| Spring Data JPA | Database operations |
| Hibernate | ORM |
| MySQL | Relational database |
| Apache Kafka | Event-driven communication |
| Spring Kafka | Kafka integration |
| Maven | Build management |
| Lombok | Boilerplate reduction |
| Docker | Kafka deployment |
| Postman | API testing |

## 4. Microservices

### 4.1 Ride Service

**Port:** 8083

Responsibilities:

- Create ride requests.
- Store ride information in MySQL.
- Publish ride-requested events to Kafka.
- Consume driver-matched events.
- Update ride with assigned driver ID.
- Start and complete rides.
- Retrieve ride information.

### 4.2 Matching Service

**Port:** 8084

Responsibilities:

- Consume `ride.requested` events.
- Find nearby drivers using Location Service.
- Select a suitable driver.
- Publish `ride.matched` events.
- Handle driver matching logic.

### 4.3 Location Service

**Port:** 8082

Responsibilities:

- Add or update driver locations.
- Find nearby drivers using latitude and longitude.
- Search drivers within a specified radius.
- Delete driver location information.

## 5. Ride Booking Workflow

1. Driver registers or updates their location.
2. Rider sends a ride request to Ride Service.
3. Ride Service saves ride details in MySQL.
4. Ride Service publishes `RideRequestedEvent` to Kafka.
5. Matching Service consumes the event.
6. Matching Service requests nearby drivers from Location Service.
7. Matching Service selects a suitable driver.
8. Matching Service publishes `RideMatchedEvent`.
9. Ride Service consumes the matching event.
10. Ride Service updates the driver ID and ride status to `ACCEPTED`.

### Kafka Communication

| Topic | Producer | Consumer |
|---|---|---|
| `ride.requested` | Ride Service | Matching Service |
| `ride.matched` | Matching Service | Ride Service |

Both Kafka topics are configured with three partitions in the current development environment.

## 6. Prerequisites

Install the following:

- Java JDK 21
- Maven
- MySQL Server
- Docker Desktop
- Postman

Verify installations:

```bash
java -version
mvn -version
docker --version
```

## 7. Project Setup

### Step 1: Clone Repository

```bash
git clone <YOUR_GITHUB_REPOSITORY_URL>
cd <PROJECT_DIRECTORY>
```

### Step 2: Create MySQL Database

```sql
CREATE DATABASE uber;
```

Configure database connection in Ride Service:

```yaml
spring:
  datasource:
    url: jdbc:mysql://localhost:3306/uber
    username: root
    password: 12345678
    driver-class-name: com.mysql.cj.jdbc.Driver

  jpa:
    hibernate:
      ddl-auto: update
    show-sql: true
```

Change credentials according to your local MySQL configuration.

### Step 3: Start Kafka

Start Kafka using Docker Compose:

```bash
docker compose up -d
```

Check running containers:

```bash
docker ps
```

Verify Kafka connectivity:

```bash
nc -zv localhost 9092
```

### Step 4: Create Kafka Topics

Create `ride.requested`:

```bash
docker exec -it kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --create \
  --topic ride.requested \
  --partitions 3 \
  --replication-factor 1
```

Create `ride.matched`:

```bash
docker exec -it kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --create \
  --topic ride.matched \
  --partitions 3 \
  --replication-factor 1
```

List Kafka topics:

```bash
docker exec -it kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --list
```

### Step 5: Build Services

Run the following command inside each service directory:

```bash
mvn clean install
```

### Step 6: Run Microservices

Open three separate terminal windows.

**Terminal 1 – Location Service**

```bash
cd location-service
mvn spring-boot:run
```

**Terminal 2 – Matching Service**

```bash
cd matching-service
mvn spring-boot:run
```

**Terminal 3 – Ride Service**

```bash
cd ride-service
mvn spring-boot:run
```

## 8. Service Configuration

| Service | Port | URL |
|---|---:|---|
| Location Service | 8082 | http://localhost:8082 |
| Matching Service | 8084 | http://localhost:8084 |
| Ride Service | 8083 | http://localhost:8083 |

### MySQL Configuration

```text
Host: localhost
Port: 3306
Database: uber
Username: root
Password: 12345678
```

### Kafka Configuration

```text
Bootstrap Server: localhost:9092
Topic 1: ride.requested
Topic 2: ride.matched
Partitions: 3
```

## 9. REST API Documentation

### Location Service APIs

#### 1. Add or Update Driver

**POST**

```http
http://localhost:8082/api/v1/locations/drivers/update
```

Request Body:

```json
{
  "driverId": "driver:3",
  "latitude": 12.9600,
  "longitude": 77.6100
}
```

#### 2. Get Nearby Drivers

**GET**

```http
http://localhost:8082/api/v1/locations/drivers/nearby?latitude=12.9600&longitude=77.6099&radius=5.0
```

Query Parameters:

| Parameter | Description |
|---|---|
| latitude | Search latitude |
| longitude | Search longitude |
| radius | Search radius in kilometres |

#### 3. Delete Driver

**DELETE**

```http
http://localhost:8082/api/v1/locations/drivers/driver:3
```

### Ride Service APIs

#### 1. Request a Ride

**POST**

```http
http://localhost:8083/api/v1/rides/request
```

Request Body:

```json
{
  "riderId": "rider1",
  "pickupLatitude": 12.9600,
  "pickupLongitude": 77.6099,
  "pickupAddress": "MG Road, Bangalore",
  "dropLatitude": 12.9352,
  "dropLongitude": 77.6245,
  "dropAddress": "KLM Mall, Bangalore"
}
```

#### 2. Get Ride Details

**GET**

```http
http://localhost:8083/api/v1/rides/{rideId}
```

Example:

```http
http://localhost:8083/api/v1/rides/c3b72b25-7dba-4e22-83a7-6e225edccef6
```

#### 3. Start Ride

**PUT**

```http
http://localhost:8083/api/v1/rides/{rideId}/start
```

#### 4. Complete Ride

**PUT**

```http
http://localhost:8083/api/v1/rides/{rideId}/complete
```

## 10. Postman Testing

The project includes a Postman collection named:

```text
uber-miceroservice
```

Available requests:

| Request | Method | Service |
|---|---|---|
| Add driver | POST | Location |
| Get driver nearby | GET | Location |
| Rides request | POST | Ride |
| Ride accept / get details | GET | Ride |
| Ride start | PUT | Ride |
| Ride complete | PUT | Ride |
| Driver delete | DELETE | Location |

### Recommended Testing Sequence

1. Add or update driver.
2. Get nearby drivers.
3. Request a ride.
4. Check ride details.
5. Verify driver assignment.
6. Start the ride.
7. Complete the ride.
8. Delete driver location if required.

**Note:** The `ride accept` request in the supplied Postman collection is a GET request for ride details. Driver assignment happens automatically through Kafka.

## 11. Kafka Event Examples

### RideRequestedEvent

```json
{
  "rideId": "3401d604-902d-4d2b-90bb-5cfce730ac38",
  "riderId": "rider1",
  "pickupLatitude": 12.9600,
  "pickupLongitude": 77.6099,
  "pickupAddress": "MG Road, Bangalore",
  "dropLatitude": 12.9352,
  "dropLongitude": 77.6245,
  "dropAddress": "KLM Mall, Bangalore"
}
```

### RideMatchedEvent

```json
{
  "rideId": "3401d604-902d-4d2b-90bb-5cfce730ac38",
  "riderId": "rider1",
  "driverId": "driver:3",
  "driverLatitude": 12.9600,
  "driverLongitude": 77.6100,
  "distanceToPickupKm": 1.5
}
```

The example distance is illustrative.

## 12. Monitor Kafka Messages

Consume ride-requested events:

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic ride.requested \
  --from-beginning \
  --property print.key=true
```

Consume ride-matched events:

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic ride.matched \
  --from-beginning \
  --property print.key=true
```

## 13. Database Verification

Connect to MySQL:

```bash
mysql -u root -p
```

Select database:

```sql
USE uber;
```

Get latest rides:

```sql
SELECT
    id,
    rider_id,
    driver_id,
    status,
    created_at
FROM rides
ORDER BY created_at DESC
LIMIT 10;
```

Get accepted rides:

```sql
SELECT *
FROM rides
WHERE status = 'ACCEPTED';
```

Find rides without assigned drivers:

```sql
SELECT *
FROM rides
WHERE driver_id IS NULL;
```

## 14. Ride Status Lifecycle

```text
REQUESTED
    |
    v
MATCHING
    |
    v
ACCEPTED
    |
    v
STARTED
    |
    v
COMPLETED
```

Additional failure states to support:

- NO_DRIVER_AVAILABLE
- CANCELLED

## 15. Future Enhancements

- Redis-based real-time driver location tracking.
- Geospatial indexing for nearby-driver search.
- Driver online/offline availability management.
- Driver acceptance and rejection workflow.
- Multiple-driver matching and retry mechanism.
- Ride cancellation.
- Matching timeout and failure handling.
- Kafka retry and dead-letter topics.
- API Gateway.
- Spring Security and JWT authentication.
- OpenTelemetry distributed tracing.
- Centralized logging and monitoring.
- Docker Compose deployment for all services.
- Kubernetes deployment.
- Unit and integration testing.

## 16. Learning Outcomes

This project demonstrates:

- Microservices architecture.
- REST API development using Spring Boot.
- Event-driven architecture.
- Asynchronous messaging using Apache Kafka.
- MySQL database integration.
- Spring Data JPA and Hibernate.
- Inter-service REST communication.
- Location-based driver discovery.
- Ride lifecycle management.
- Docker-based infrastructure.
- Postman API testing.

## 17. Author

**Sachin Nagar**

Backend Software Engineer

**Technologies:** Java | Spring Boot | Microservices | Kafka | MySQL | Python

---

**Note:** This README documents the current development setup and supplied API collection. Update repository URL, project directory names, and configuration values before publishing.
