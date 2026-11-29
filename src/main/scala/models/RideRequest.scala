package models

final case class PassengerId(value: Int)
final case class RideId(value: Int)

final case class RideRequest(
  rideId: RideId,
  passengerId: PassengerId,
  pickup: Location,
  dropoff: Location
)