package fr.valeuriad.data.common

import org.apache.spark.sql.SparkSession

object SparkSessionBuilder {

  /** Construit une SparkSession unique pour nos jobs. */
  def sparkSessionBuilder(): SparkSession = {
    SparkSession.builder()
      .appName("data_gouv_exploiter-job")
      .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
      .master(sys.props.getOrElse("spark.master", "local[*]"))
      .config("spark.sql.ansi.enabled", "false")
      .getOrCreate()
  }

}

