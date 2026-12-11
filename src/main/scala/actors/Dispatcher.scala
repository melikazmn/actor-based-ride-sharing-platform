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
      fare: Option[Double]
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
      driverId: Int,
      rideId: Int
  ) extends Command

  private final case class PaymentPreparationResolved(
      driverId: Int,
      rideId: Int,
      attempt: Int,
      result: Try[Bank.PreparationResult]
  ) extends Command

  private final case class PaymentConfirmationResolved(
      driverId: Int,
      rideId: Int,
      attempt: Int,
      result: Try[Bank.PaymentResult]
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

      val aggregatorAdapter = context.messageAdapter[
        RideRequestAggregator.Prepared
      ](RidePrepared.apply)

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

      def finishRide(
          driverId: Int,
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

          drivers.get(driverId).foreach { record =>
            if record.status == DriverStatus.PaymentPending(rideId) then
              drivers = drivers.updated(
                driverId,
                record.copy(status = DriverStatus.Available)
              )
              record.actor ! Driver.RideCompleted
          }

          rideByPassenger -= ride.request.passengerId
          ridesById -= rideId
          attemptedDriversByRide -= rideId
        }

      def preparePayment(driverId: Int, rideId: Int, attempt: Int): Unit =
        ridesById.get(rideId).foreach { ride =>
          ride.fare match
            case Some(fare) =>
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
                PaymentPreparationResolved(driverId, rideId, attempt, result)
              }

            case None =>
              finishRide(
                driverId,
                rideId,
                Bank.PaymentResult(rideId, false, "Fare was not available.")
              )
        }

      def confirmPayment(driverId: Int, rideId: Int, attempt: Int): Unit =
        context.ask[Bank.Command, Bank.PaymentResult](
          bank,
          replyTo => Bank.ConfirmTransfer(rideId, replyTo)
        ) { result =>
          PaymentConfirmationResolved(driverId, rideId, attempt, result)
        }

      def finishUnassignedRide(rideId: Int): Unit =
        ridesById.get(rideId).foreach { ride =>
          println(s"No driver could be assigned to ride $rideId.")
          ride.passenger ! Passenger.RideRejected
          rideByPassenger -= ride.request.passengerId
        }
        ridesById -= rideId
        attemptedDriversByRide -= rideId

      def offerNextDriver(rideId: Int): Unit =
        ridesById.get(rideId) match
          case None =>
            ()

          case Some(ride) =>
            val alreadyTried =
              attemptedDriversByRide.getOrElse(rideId, Set.empty)
            val nextDriver = drivers.iterator
              .filter { case (id, record) =>
                record.status == DriverStatus.Available && !alreadyTried
                  .contains(id)
              }
              .toList
              .sortBy { case (id, record) =>
                (record.location.distance(ride.request.pickup), id)
              }
              .headOption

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

      Behaviors.receiveMessage {
        case RequestRide(passengerId, pickup, dropoff, passenger) =>
          if rideByPassenger.contains(passengerId) then
            println(
              s"Passenger $passengerId already has a pending or active ride."
            )
            passenger ! Passenger.RideRejected
          else
            val request = RideRequest(nextRideId, passengerId, pickup, dropoff)
            nextRideId += 1
            ridesById = ridesById.updated(
              request.rideId,
              RideContext(request, passenger, None)
            )
            rideByPassenger =
              rideByPassenger.updated(passengerId, request.rideId)
            println(
              s"Preparing ride ${request.rideId} for passenger ${request.passengerId}."
            )
            context.spawnAnonymous(
              RideRequestAggregator(
                request,
                blacklist,
                pricing,
                aggregatorAdapter
              )
            )
          Behaviors.same

        case RidePrepared(prepared) =>
          val request = prepared.request
          ridesById.get(request.rideId) match
            case Some(ride)
                if ride.request.passengerId == request.passengerId =>
              if prepared.eligible then
                println(
                  s"Passenger ${request.passengerId} is eligible; fare is ${prepared.fare}."
                )
                ridesById = ridesById.updated(
                  request.rideId,
                  ride.copy(fare = Some(prepared.fare))
                )
                offerNextDriver(request.rideId)
              else
                println(s"Passenger ${request.passengerId} is blacklisted.")
                ride.passenger ! Passenger.RideRejected
                rideByPassenger -= request.passengerId
                ridesById -= request.rideId
            case _ =>
              println(
                s"Ignoring stale preparation result for ride ${request.rideId}."
              )
          Behaviors.same

        case DriverOfferResolved(
              driverId,
              rideId,
              Success(Driver.OfferAccepted)
            ) =>
          drivers.get(driverId) match
            case Some(record)
                if record.status == DriverStatus.Offered(rideId) =>
              drivers = drivers.updated(
                driverId,
                record.copy(status = DriverStatus.OnTrip(rideId))
              )
              ridesById.get(rideId).foreach { ride =>
                println(s"Driver $driverId accepted ride $rideId.")
                ride.passenger ! Passenger.RideAccepted
                context.scheduleOnce(
                  2.seconds,
                  context.self,
                  RideCompleted(driverId, rideId)
                )
              }
            case _ =>
              println(
                s"Ignoring stale acceptance from driver $driverId for ride $rideId."
              )
          Behaviors.same

        case RideCompleted(driverId, rideId) =>
          drivers.get(driverId) match
            case Some(record) if record.status == DriverStatus.OnTrip(rideId) =>
              drivers = drivers.updated(
                driverId,
                record.copy(status = DriverStatus.PaymentPending(rideId))
              )
              println(s"Ride $rideId completed; preparing its payment.")
              preparePayment(driverId, rideId, attempt = 0)
            case _ =>
              println(s"Ignoring stale completion for ride $rideId from driver $driverId.")
          Behaviors.same

        case PaymentPreparationResolved(
              driverId,
              rideId,
              _,
              Success(Bank.TransferPrepared(_))
            ) =>
          println(s"Bank prepared payment for ride $rideId; confirming it.")
          confirmPayment(driverId, rideId, attempt = 0)
          Behaviors.same

        case PaymentPreparationResolved(
              driverId,
              rideId,
              _,
              Success(Bank.TransferRejected(result))
            ) =>
          finishRide(driverId, rideId, result)
          Behaviors.same

        case PaymentPreparationResolved(
              driverId,
              rideId,
              _,
              Success(Bank.TransferAlreadyProcessed(result))
            ) =>
          finishRide(driverId, rideId, result)
          Behaviors.same

        case PaymentPreparationResolved(driverId, rideId, attempt, Failure(_))
            if attempt == 0 =>
          println(s"No preparation reply for ride $rideId; retrying once.")
          preparePayment(driverId, rideId, attempt = 1)
          Behaviors.same

        case PaymentPreparationResolved(driverId, rideId, _, Failure(_)) =>
          finishRide(
            driverId,
            rideId,
            Bank.PaymentResult(rideId, false, "Bank did not prepare the payment.")
          )
          Behaviors.same

        case PaymentConfirmationResolved(driverId, rideId, _, Success(result)) =>
          finishRide(driverId, rideId, result)
          Behaviors.same

        case PaymentConfirmationResolved(driverId, rideId, attempt, Failure(_))
            if attempt == 0 =>
          println(s"No confirmation reply for ride $rideId; retrying once.")
          confirmPayment(driverId, rideId, attempt = 1)
          Behaviors.same

        case PaymentConfirmationResolved(driverId, rideId, _, Failure(_)) =>
          finishRide(
            driverId,
            rideId,
            Bank.PaymentResult(rideId, false, "Bank did not confirm the payment.")
          )
          Behaviors.same

        case DriverOfferResolved(
              driverId,
              rideId,
              Success(Driver.OfferRejected)
            ) =>
          drivers.get(driverId).foreach { record =>
            if record.status == DriverStatus.Offered(rideId) then
              drivers = drivers.updated(
                driverId,
                record.copy(status = DriverStatus.Available)
              )
          }
          println(
            s"Driver $driverId rejected ride $rideId; trying the next driver."
          )
          offerNextDriver(rideId)
          Behaviors.same

        case DriverOfferResolved(driverId, rideId, Failure(_)) =>
          drivers.get(driverId).foreach { record =>
            if record.status == DriverStatus.Offered(rideId) then
              drivers = drivers.updated(
                driverId,
                record.copy(status = DriverStatus.Available)
              )
          }
          println(
            s"Driver $driverId did not answer ride $rideId; treating it as a rejection."
          )
          offerNextDriver(rideId)
          Behaviors.same
      }
    }
