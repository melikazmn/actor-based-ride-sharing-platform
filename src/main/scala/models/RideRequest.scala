package models

final case class RideRequest(
  rideId: Int,
  passengerId: Int,
  pickup: Location,
  dropoff: Location
)
