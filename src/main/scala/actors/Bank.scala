package actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors

object Bank:

  final case class PaymentResult(rideId: Int, succeeded: Boolean,message: String)

  sealed trait PreparationResult
  final case class TransferPrepared(rideId: Int) extends PreparationResult
  final case class TransferRejected(result: PaymentResult) extends PreparationResult
  final case class TransferAlreadyProcessed(result: PaymentResult) extends PreparationResult

  final case class Balances(passengerBalances: Map[Int, Double], driverBalances: Map[Int, Double])

  final case class AccountBalance(accountId: Int, balance: Option[Double])




  sealed trait Command

  final case class PrepareTransfer(
      rideId: Int,
      passengerId: Int,
      driverId: Int,
      amount: Double,
      replyTo: ActorRef[PreparationResult]
  ) extends Command

  final case class ConfirmTransfer(
      rideId: Int,
      replyTo: ActorRef[PaymentResult]
  ) extends Command

  final case class GetBalances(
      replyTo: ActorRef[Balances]
  ) extends Command

  final case class GetPassengerBalance(
      passengerId: Int,
      replyTo: ActorRef[AccountBalance]
  ) extends Command

  final case class GetDriverBalance(
      driverId: Int,
      replyTo: ActorRef[AccountBalance]
  ) extends Command


  private final case class PendingTransfer(
      passengerId: Int,
      driverId: Int,
      amount: Double
  )

  def apply(
      initialPassengerBalances: Map[Int, Double],
      initialDriverBalances: Map[Int, Double]
  ): Behavior[Command] =
    Behaviors.setup { _ =>
      var passengerBalances = initialPassengerBalances
      var driverBalances = initialDriverBalances
      var pendingTransfers = Map.empty[Int, PendingTransfer]
      var processedPayments = Map.empty[Int, PaymentResult]

      Behaviors.receiveMessage {
        case GetBalances(replyTo) =>
          replyTo ! Balances(passengerBalances, driverBalances)
          Behaviors.same

        case GetPassengerBalance(passengerId, replyTo) =>
          replyTo ! AccountBalance(
            passengerId,
            passengerBalances.get(passengerId)
          )
          Behaviors.same

        case GetDriverBalance(driverId, replyTo) =>
          replyTo ! AccountBalance(
            driverId,
            driverBalances.get(driverId)
          )
          Behaviors.same

        case PrepareTransfer(rideId, passengerId, driverId, amount, replyTo) =>
          processedPayments.get(rideId) match
            case Some(previousResult) =>
              replyTo ! TransferAlreadyProcessed(previousResult)

            case None =>
              pendingTransfers.get(rideId) match
                case Some(existing)
                    if existing == PendingTransfer(passengerId, driverId, amount) =>
                  replyTo ! TransferPrepared(rideId)

                case Some(_) =>
                  replyTo ! TransferRejected(
                    PaymentResult(
                      rideId,
                      succeeded = false,
                      "Ride ID was reused for a different transfer."
                    )
                  )

                case None =>
                  val reservedForPassenger = pendingTransfers.values
                    .filter(_.passengerId == passengerId)
                    .map(_.amount)
                    .sum
                  val availableBalance =
                    passengerBalances.getOrElse(passengerId, 0.0) - reservedForPassenger
                  val rejectionMessage =
                    if amount <= 0.0 || !java.lang.Double.isFinite(amount) then
                      Some("Invalid fare.")
                    else if !passengerBalances.contains(passengerId) ||
                      !driverBalances.contains(driverId) then
                      Some("Account not found.")
                    else if availableBalance < amount then
                      Some("Insufficient funds.")
                    else
                      None

                  rejectionMessage match
                    case Some(message) =>
                      val result = PaymentResult(
                        rideId,
                        succeeded = false,
                        message
                      )
                      processedPayments =
                        processedPayments.updated(rideId, result)
                      replyTo ! TransferRejected(result)

                    case None =>
                      pendingTransfers = pendingTransfers.updated(
                        rideId,
                        PendingTransfer(passengerId, driverId, amount)
                      )
                      replyTo ! TransferPrepared(rideId)

          Behaviors.same

        case ConfirmTransfer(rideId, replyTo) =>
          processedPayments.get(rideId) match
            case Some(previousResult) =>
              replyTo ! previousResult

            case None =>
              pendingTransfers.get(rideId) match
                case Some(transfer) =>
                  passengerBalances = passengerBalances.updated(
                    transfer.passengerId,
                    passengerBalances(transfer.passengerId) - transfer.amount
                  )
                  driverBalances = driverBalances.updated(
                    transfer.driverId,
                    driverBalances(transfer.driverId) + transfer.amount
                  )

                  val result = PaymentResult(
                    rideId,
                    succeeded = true,
                    "Payment succeeded."
                  )
                  pendingTransfers -= rideId
                  processedPayments = processedPayments.updated(rideId, result)
                  replyTo ! result

                case None =>
                  replyTo ! PaymentResult(
                    rideId,
                    succeeded = false,
                    "Transfer was not prepared."
                  )

          Behaviors.same
      }
    }
