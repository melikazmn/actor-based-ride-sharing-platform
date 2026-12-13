package actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import akka.util.Timeout
import models.{Location, RideRequest}
import scala.concurrent.duration.*
import scala.util.{Failure, Success, Try}

object Dispatcher:

  enum DriverStatus:
    case Available
    case Offered(rideId: Int)
    case OnTrip(rideId: Int)
    case PaymentPending(rideId: Int)

  private final case class DriverRecord(
      actor: ActorRef[Driver.Command],
      location: Location,
      status: DriverStatus
  )

  final case class DriverRegistration(
      driverId: Int,
      location: Location,
      actor: ActorRef[Driver.Command]
  )

  private final case class RideContext(
      request: RideRequest,
      passenger: ActorRef[Passenger.Command],
      fare: Option[Double],
      driverId: Option[Int]
  )

  sealed trait Command

  final case class RequestRide(
      passengerId: Int,
      pickup: Location,
      dropoff: Location,
      passenger: ActorRef[Passenger.Command]
  ) extends Command

  private final case class RidePrepared(
      result: RideRequestAggregator.Prepared
  ) extends Command

  private final case class DriverOfferResolved(
      driverId: Int,
      rideId: Int,
      result: Try[Driver.OfferResponse]
  ) extends Command

  private final case class RideCompleted(
      rideId: Int
  ) extends Command

  private final case class PaymentPreparationResolved(
      rideId: Int,
      result: Try[Bank.PreparationResult]
  ) extends Command

  private final case class PaymentConfirmationResolved(
      rideId: Int,
      result: Try[Bank.PaymentResult]
  ) extends Command

  private enum PaymentPhase:
    case Prepare
    case Confirm

  private final case class RetryPayment(
      rideId: Int,
      phase: PaymentPhase
  ) extends Command

  def apply(
      initialDrivers: List[DriverRegistration],
      blacklist: ActorRef[PassengerBlacklist.Command],
      pricing: ActorRef[PricingService.Command],
      bank: ActorRef[Bank.Command],
      rideMonitor: ActorRef[RideMonitor.Command]
  ): Behavior[Command] =

    Behaviors.setup { context =>
      implicit val offerTimeout: Timeout = Timeout(3.seconds)

      val aggregatorAdapter =
        context.messageAdapter[RideRequestAggregator.Prepared](
          RidePrepared.apply
        )

      var drivers = initialDrivers.map { registration =>
        registration.driverId -> DriverRecord(
          registration.actor,
          registration.location,
          DriverStatus.Available
        )
      }.toMap

      var ridesById = Map.empty[Int, RideContext]
      var rideByPassenger = Map.empty[Int, Int]
      var attemptedDriversByRide = Map.empty[Int, Set[Int]]
      var nextRideId = 1

      def paymentIsPending(rideId: Int): Boolean =
        ridesById.get(rideId).exists { ride =>
          ride.driverId.exists { driverId =>
            drivers.get(driverId).exists(
              _.status == DriverStatus.PaymentPending(rideId)
            )
          }
        }

      def finishRide(
          rideId: Int,
          paymentResult: Bank.PaymentResult
      ): Unit =
        ridesById.get(rideId).foreach { ride =>
          println(
            s"Ride $rideId completed. Payment succeeded: ${paymentResult.succeeded}."
          )
          ride.passenger ! Passenger.RideCompleted(
            rideId,
            paymentResult.succeeded
          )
          ride.fare.foreach { fare =>
            rideMonitor ! RideMonitor.RecordCompletedRide(
              rideId,
              fare,
              paymentResult.succeeded
            )
          }

          ride.driverId.foreach { driverId =>
            drivers.get(driverId).foreach { record =>
              if record.status == DriverStatus.PaymentPending(rideId) then
                drivers = drivers.updated(
                  driverId,
                  record.copy(status = DriverStatus.Available)
                )
                record.actor ! Driver.RideCompleted
            }
          }

          rideByPassenger -= ride.request.passengerId
          ridesById -= rideId
          attemptedDriversByRide -= rideId
        }

      def preparePayment(rideId: Int): Unit =
        ridesById.get(rideId).foreach { ride =>
          (ride.driverId, ride.fare) match
            case (Some(driverId), Some(fare)) =>
              context.ask[Bank.Command, Bank.PreparationResult](
                bank,
                replyTo =>
                  Bank.PrepareTransfer(
                    rideId,
                    ride.request.passengerId,
                    driverId,
                    fare,
                    replyTo
                  )
              ) { result =>
                PaymentPreparationResolved(rideId, result)
              }

            case _ =>
              finishRide(
                rideId,
                Bank.PaymentResult(
                  rideId,
                  false,
                  "Fare or assigned Driver was not available."
                )
              )
        }

      def confirmPayment(rideId: Int): Unit =
        context.ask[Bank.Command, Bank.PaymentResult](
          bank,
          replyTo => Bank.ConfirmTransfer(rideId, replyTo)
        ) { result =>
          PaymentConfirmationResolved(rideId, result)
        }

      def finishUnassignedRide(rideId: Int): Unit =
        ridesById.get(rideId).foreach { ride =>
          println(s"No driver could be assigned to ride $rideId.")
          ride.passenger ! Passenger.RideRejected(
            Passenger.RideRejectionReason.NoDriverAvailable
          )
          rideByPassenger -= ride.request.passengerId
        }
        ridesById -= rideId
        attemptedDriversByRide -= rideId

      def offerNextDriver(rideId: Int): Unit =
        ridesById.get(rideId) match
          case None => ()

          case Some(ride) =>
            val alreadyTried = attemptedDriversByRide.getOrElse(rideId, Set.empty)

            val nextDriver = drivers.iterator.filter {
              case (id, record) =>
                record.status == DriverStatus.Available && !alreadyTried.contains(id)
              }.toList.sortBy {
                case (id, record) =>
                  (record.location.distance(ride.request.pickup), id)
              }.headOption

            nextDriver match
              case None =>
                finishUnassignedRide(rideId)

              case Some((driverId, record)) =>
                drivers = drivers.updated(
                  driverId,
                  record.copy(status = DriverStatus.Offered(rideId))
                )
                attemptedDriversByRide = attemptedDriversByRide.updated(
                  rideId,
                  alreadyTried + driverId
                )

                println(s"Offering ride $rideId to driver $driverId.")
                context.ask[Driver.Command, Driver.OfferResponse](
                  record.actor,
                  replyTo => Driver.OfferRide(rideId, replyTo)
                ) { result =>
                  DriverOfferResolved(driverId, rideId, result)
                }

      // Request handling: create ride state, then start the Aggregator pattern.
      def handleRideRequest(request: RequestRide): Behavior[Command] =
        if rideByPassenger.contains(request.passengerId) then
          println(
            s"Passenger ${request.passengerId} already has a pending or active ride."
          )
          request.passenger ! Passenger.RideRejected(Passenger.RideRejectionReason.AlreadyHasRide)
        else
          val rideRequest = RideRequest(
            nextRideId,
            request.passengerId,
            request.pickup,
            request.dropoff
          )
          nextRideId += 1
          ridesById = ridesById.updated(
            rideRequest.rideId,
            RideContext(rideRequest, request.passenger, None, None)
          )
          rideByPassenger = rideByPassenger.updated(request.passengerId, rideRequest.rideId)
          println(s"Preparing ride ${rideRequest.rideId} for passenger ${rideRequest.passengerId}.")

          context.spawnAnonymous(
            RideRequestAggregator(
              rideRequest,
              blacklist,
              pricing,
              aggregatorAdapter
            )
          )
        Behaviors.same


      def handleRidePrepared(prepared: RideRequestAggregator.Prepared): Behavior[Command] =
        val request = prepared.request
        ridesById.get(request.rideId) match
          case Some(ride) =>
            if prepared.eligible then
              println(s"Passenger ${request.passengerId} is eligible; fare is ${prepared.fare}.")
              ridesById = ridesById.updated(
                request.rideId,
                ride.copy(fare = Some(prepared.fare))
              )
              offerNextDriver(request.rideId)

            else if prepared.preparationFailed then
              println(s"Ride preparation timed out for passenger ${request.passengerId}; rejecting request.")
              ride.passenger ! Passenger.RideRejected(
                Passenger.RideRejectionReason.RidePreparationTimedOut
              )
              rideByPassenger -= request.passengerId
              ridesById -= request.rideId

            else
              println(s"Passenger ${request.passengerId} is blacklisted.")
              ride.passenger ! Passenger.RideRejected(
                Passenger.RideRejectionReason.PassengerBlacklisted
              )
              rideByPassenger -= request.passengerId
              ridesById -= request.rideId
          case _ =>
            println(s"Ignoring stale preparation result for ride ${request.rideId}.")
        Behaviors.same


      def handleDriverOfferResolved(resolution: DriverOfferResolved
      ): Behavior[Command] =
        val driverId = resolution.driverId
        val rideId = resolution.rideId

        resolution.result match
          case Success(Driver.OfferAccepted) =>
            drivers.get(driverId) match
              case Some(record)
                  if record.status == DriverStatus.Offered(rideId) =>
                    ridesById.get(rideId).foreach { ride =>
                      drivers = drivers.updated(
                        driverId,
                        record.copy(status = DriverStatus.OnTrip(rideId))
                      )
                      ridesById = ridesById.updated(
                        rideId,
                        ride.copy(driverId = Some(driverId))
                      )
                      println(s"Driver $driverId accepted ride $rideId.")
                      ride.passenger ! Passenger.RideAccepted
                      // Each accepted ride has a fixed simulated duration of two seconds.
                      context.scheduleOnce(
                        2.seconds,
                        context.self,
                        RideCompleted(rideId)
                      )
                    }
              case _ =>
                println(
                  s"Ignoring stale acceptance from driver $driverId for ride $rideId."
                )

          case Success(Driver.OfferRejected) =>
            makeDriverAvailableAgain(driverId, rideId)
            println(
              s"Driver $driverId rejected ride $rideId; trying the next driver."
            )
            offerNextDriver(rideId)

          case Failure(_) =>
            makeDriverAvailableAgain(driverId, rideId)
            // An unanswered offer times out and is treated as a rejection;
            // the Dispatcher then tries the next closest available Driver.
            println(
              s"Driver $driverId did not answer ride $rideId; treating it as a rejection."
            )
            offerNextDriver(rideId)

        Behaviors.same

      def makeDriverAvailableAgain(driverId: Int, rideId: Int): Unit =
        drivers.get(driverId).foreach { record =>
          if record.status == DriverStatus.Offered(rideId) then
            drivers = drivers.updated(
              driverId,
              record.copy(status = DriverStatus.Available)
            )
        }


      def handleRideCompleted(rideId: Int): Behavior[Command] =
        ridesById.get(rideId).flatMap(_.driverId) match
          case Some(driverId)
              if drivers.get(driverId).exists(
                _.status == DriverStatus.OnTrip(rideId)
              ) =>
                drivers = drivers.updated(
                  driverId,
                  drivers(driverId).copy(status = DriverStatus.PaymentPending(rideId))
                )
                println(s"Ride $rideId completed; preparing its payment.")
                preparePayment(rideId)
          case _ =>
            println(s"Ignoring stale completion for ride $rideId.")
        Behaviors.same

      // Payment handshake: prepare, confirm, and retry after missing acknowledgements.
      def handlePaymentPreparation(
          resolution: PaymentPreparationResolved
      ): Behavior[Command] =
        resolution.result match
          case Success(Bank.TransferPrepared(_)) =>
            println(
              s"Bank prepared payment for ride ${resolution.rideId}; confirming it."
            )
            confirmPayment(resolution.rideId)

          case Success(Bank.TransferRejected(result)) =>
            finishRide(resolution.rideId, result)

          case Success(Bank.TransferAlreadyProcessed(result)) =>
            finishRide(resolution.rideId, result)

          case Failure(_) =>
            if paymentIsPending(resolution.rideId) then
              println(
                s"No preparation acknowledgement for ride ${resolution.rideId}; retrying."
              )
              context.scheduleOnce(
                1.second,
                context.self,
                RetryPayment(resolution.rideId, PaymentPhase.Prepare)
              )
        Behaviors.same

      def handlePaymentConfirmation(
          resolution: PaymentConfirmationResolved
      ): Behavior[Command] =
        resolution.result match
          case Success(result) =>
            finishRide(resolution.rideId, result)

          case Failure(_) =>
            if paymentIsPending(resolution.rideId) then
              println(
                s"No payment acknowledgement for ride ${resolution.rideId}; retrying."
              )
              context.scheduleOnce(
                1.second,
                context.self,
                RetryPayment(resolution.rideId, PaymentPhase.Confirm)
              )
        Behaviors.same

      def handlePaymentRetry(rideId: Int, phase: PaymentPhase): Behavior[Command] =
        if paymentIsPending(rideId) then
          phase match
            case PaymentPhase.Prepare => preparePayment(rideId)
            case PaymentPhase.Confirm => confirmPayment(rideId)
        Behaviors.same


      Behaviors.receiveMessage {
        case request: RequestRide =>
          handleRideRequest(request)

        case RidePrepared(prepared) =>
          handleRidePrepared(prepared)

        case resolution: DriverOfferResolved =>
          handleDriverOfferResolved(resolution)

        case RideCompleted(rideId) =>
          handleRideCompleted(rideId)

        case resolution: PaymentPreparationResolved =>
          handlePaymentPreparation(resolution)

        case resolution: PaymentConfirmationResolved =>
          handlePaymentConfirmation(resolution)

        case RetryPayment(rideId, phase) =>
          handlePaymentRetry(rideId, phase)
      }
    }
