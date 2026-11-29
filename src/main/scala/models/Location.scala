package models

case class Location(x: Double, y: Double):
    def distance(secondLocation: Location): Double =
        val dx = x - secondLocation.x
        val dy = y - secondLocation.y
        Math.sqrt(dx * dx + dy * dy)
