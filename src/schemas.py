from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    DecimalType,
    TimestampType
)


# ==========================================
# TRIPS SCHEMA
# ==========================================

TRIP_SCHEMA = StructType([

    StructField("trip_id", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("vehicle_id", StringType(), False),
    StructField("vehicle_type", StringType(), False),

    StructField("start_station", StringType(), False),
    StructField("end_station", StringType(), True),

    StructField("city", StringType(), False),
    StructField("status", StringType(), False),

    StructField("duration_s", IntegerType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("battery_pct", IntegerType(), True),
    StructField("price_mad", DecimalType(12, 2), True),

    StructField("event_time", TimestampType(), False)
])


# ==========================================
# STATIONS SCHEMA
# ==========================================

STATION_SCHEMA = StructType([

    StructField("station_id", StringType(), False),
    StructField("name", StringType(), False),
    StructField("city", StringType(), False),
    StructField("district", StringType(), False),
    StructField("zone_type", StringType(), False),

    StructField("capacity", IntegerType(), False),
    StructField("latitude", DoubleType(), False),
    StructField("longitude", DoubleType(), False)
])