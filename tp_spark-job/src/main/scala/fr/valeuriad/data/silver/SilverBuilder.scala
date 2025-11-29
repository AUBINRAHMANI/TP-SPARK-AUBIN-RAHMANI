package fr.valeuriad.data.silver
import fr.valeuriad.data.common.SparkSessionBuilder
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.functions
import org.apache.spark.sql.functions.{col, current_timestamp, date_format, trim, upper}

/**
 * Construction de la zone Silver à partir des données Bronze.
 * Ici on commence à structurer un peu mieux les datasets :
 * - ajout d’une date d’ingestion
 * - normalisation de certaines colonnes
 * - jointures avec les académies pour enrichir les datasets
 */

object SilverBuilder {

  /**
   * Lecture générique d’un CSV en Bronze.
   * On conserve l’inférence de schéma pour s’adapter aux fichiers bruts.
   */

  private def readCsv(spark: SparkSession, path: String): DataFrame =
    spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .option("sep", ";")
      .csv(path)

  /**
   * Méthode d’écriture standardisée pour la Silver.
   * On écrase systématiquement (mode Overwrite)
   * et on partitionne sur la date d’ingestion pour historiser les runs.
   */

  private def writeParquet(df: DataFrame, path: String): Unit = {
    println(s"Writing data to $path")
    df.write
      .mode(SaveMode.Overwrite)
      .partitionBy("date_ingestion") // partitionnement utile pour le suivi des versions
      .parquet(path)
  }

  def main(args: Array[String]): Unit = {

    // Initialisation de la session Spark
    val spark = SparkSessionBuilder.sparkSessionBuilder()
    spark.sparkContext.setLogLevel("WARN")

    println("Spark session started for Silver layer build.")

    // Définition des chemins Bronze/Silver
    val bronzeRoot = "data/bronze"
    val silverRoot = "data/silver"

    // Bronze
    val bacPath = s"$bronzeRoot/bac/source/*.csv"
    val etabPath = s"$bronzeRoot/etablissements/source/*.csv"
    val acaPath = s"$bronzeRoot/academies/source/*csv"

    // Silver
    val silverBacPath = s"$silverRoot/bac"
    val silverEtabPath = s"$silverRoot/etablissements"
    val silverAcaPath = s"$silverRoot/academies"

    // Chargement des trois sources Bronze
    val dfBac = readCsv(spark, bacPath)
    val dfEtab = readCsv(spark, etabPath)
    val dfAca = readCsv(spark, acaPath)

    // Date d’ingestion ajoutée dans chaque dataset Silver
    val ingestionDate = date_format(current_timestamp(), "yyyy-MM-dd")

    /**
     * Préparation du dataset Académies pour les jointures.
     * L’objectif : standardiser une clé de jointure et sélectionner les colonnes utiles.
     */
    val dfAcaToJoin = dfAca
      .withColumn("join_key_aca", trim(upper(col("libelle_aca"))))
      .select("code_academie", "libelle_region_2016", "libelle_aca", "code_region_2016", "join_key_aca")

    /**
     * Construction du Silver pour les établissements.
     * On mappe les académies via une jointure, on nettoie quelques colonnes,
     * puis on ajoute la date d’ingestion.
     */

    val dfEtabSilver = dfEtab
      .withColumn("join_key_etab", trim(upper(col("Académie"))))
      .withColumnRenamed("type de l'établissement siège", "type_etablissement_siege")
      .join(
        dfAcaToJoin,
        col("join_key_etab") === col("join_key_aca"),
        "left_outer"
      )
      .withColumn("date_ingestion", ingestionDate)
      .select(
        col("libelle_aca"),
        dfAcaToJoin.col("code_academie"), // On prend le bon code (integer)
        dfAcaToJoin.col("code_region_2016"),
        col("type_etablissement_siege"),
        col("date_ingestion")
      )

    /**
     * Silver Académies : dataset quasi-identique au Bronze,
     * mais enrichi de la date d’ingestion pour le suivi.
     */
    val dfAcaSilver = dfAca.withColumn("date_ingestion", ingestionDate)

    // Petit debug pour vérifier qu’il n’y a pas de catégories bizarres dans "Voie"
    println("--- VALEURS UNIQUES POUR DEBUG 'Voie' ---")
    dfBac.select("Voie").distinct().show(false)
    println("----------------------------------------")

    println("Processing Bac data...")
    dfBac.printSchema()
    dfAca.printSchema()

    // Le CSV du bac utilise "Code académie", qu’on renomme pour préparer la jointure
    val dfBacCleaned = dfBac.withColumnRenamed("Code académie", "code_academie")

    /**
     * Construction Silver pour les données du bac.
     * L’enrichissement principal ici : rattacher chaque ligne à une région via la table académie.
     */


    val dfBacSilver = dfBacCleaned
      .join(
        dfAcaToJoin,
        Seq("code_academie"),
        "left_outer"
      )
      .withColumn("date_ingestion", ingestionDate)
      .select(
        col("libelle_aca"),
        dfBacCleaned.col("code_academie"),
        col("code_region_2016"),
        col("Session"),
        col("Sexe"),
        col("Voie"),
        col("Nombre de présents"),
        col("Nombre d'admis totaux"),
        col("date_ingestion")
      )
      // Écriture des trois datasets Silver
      writeParquet(dfBacSilver, silverBacPath)
      writeParquet(dfEtabSilver, silverEtabPath)
      writeParquet(dfAcaSilver, silverAcaPath)


    println("Silver layer build complete.")

    // --- BLOC DE DEBUG ---
    println("--- DEBUG: Valeurs 'code_academie' dans Etablissements (après cast) ---")
    dfEtabSilver.select("code_academie").distinct().orderBy(col("code_academie").asc_nulls_first).show(100, false)

    println("--- DEBUG: Valeurs 'code_academie' dans Academies (pour comparaison) ---")
    dfAcaSilver.select("code_academie").distinct().orderBy(col("code_academie").asc_nulls_first).show(100, false)
    // --- FIN BLOC DE DEBUG ---

    // Fin de la session Spark
    spark.stop()

  }

}
