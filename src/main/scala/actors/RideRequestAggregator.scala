package actors

import models.RideRequest
import akka.actor.typed.ActorRef
import akka.actor.typed.scaladsl.Behaviors
import akka.actor.typed.Behavior

object RideRequestAggregator:

    final case class Prepared(
        request: RideRequest,
        eligible: Boolean,
        fare: Double
    )

    sealed trait Command

    private final case class BlacklistReply(
        result: PassengerBlacklist.EligibilityResult
    ) extends Command

    private final case class FareReply(
       result: PricingService.FareCalculated
    ) extends Command

    def apply(
      request: RideRequest,
      blacklist: ActorRef[PassengerBlacklist.Command],
      pricing: ActorRef[PricingService.Command],
      replyTo: ActorRef[Prepared]
    ): Behavior[Command] =
        Behaviors.setup { context =>
        val blacklistReplyTo =
            context.messageAdapter[PassengerBlacklist.EligibilityResult](
            BlacklistReply.apply
            )

        val fareReplyTo =
            context.messageAdapter[PricingService.FareCalculated](
            FareReply.apply
            )

        blacklist ! PassengerBlacklist.CheckEligibility(
            request.rideId,
            request.passengerId,
            blacklistReplyTo
        )

        pricing ! PricingService.CalculateFare(
            request.rideId,
            request.pickup,
            request.dropoff,
            fareReplyTo
        )

        def waiting(
            eligibility: Option[Boolean],
            fare: Option[Double]
        ): Behavior[Command] =
            (eligibility, fare) match
            case (Some(isEligible), Some(amount)) =>
                replyTo ! Prepared(request, isEligible, amount)
                Behaviors.stopped

            case _ =>
                Behaviors.receiveMessage {
                case BlacklistReply(result)
                    if result.rideId == request.rideId && eligibility.isEmpty =>
                    waiting(Some(result.eligible), fare)

                case FareReply(result)
                    if result.rideId == request.rideId && fare.isEmpty =>
                    waiting(eligibility, Some(result.amount))

                case _ =>
                    Behaviors.same
                }

        waiting(None, None)
    }
