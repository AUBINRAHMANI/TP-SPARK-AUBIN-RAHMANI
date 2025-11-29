package fr.valeuriad.data.bronze

import fr.valeuriad.data.common.SparkSessionBuilder
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * Ce composant permet de vérifier la bonne lecture des fichiers présents en zone Bronze.
 * Le but est uniquement de charger les sources “brutes” et d’afficher quelques informations
 * pour s’assurer qu’il n’y a ni erreur de format ni problème de chemin.
 */

object BronzeCheck {
  /**
   * Fonction utilitaire pour lire un CSV en appliquant les options nécessaires.
   * On garde ici un schéma inféré automatiquement (inferSchema=true),
   * car la zone Bronze doit rester la plus proche possible des données d’origine.
   */

  private def readCsv(spark: SparkSession, path: String ): DataFrame =
    spark.read
      .option("header", "true") // indique que la première ligne contient les noms de colonnes
      .option("inferSchema","true") // tente de deviner les types automatiquement
      .option("sep", ";") // les fichiers fournis utilisent un séparateur point-virgule
      .csv(path) // lecture du chemin (pattern *.csv accepté)

  /**
   * Affiche un petit résumé : nombre de lignes, colonnes, schéma et quelques exemples.
   * Utile pour valider rapidement que le fichier est bien lu, avant de passer en Silver.
   */

  private def info(label: String, df: DataFrame): Unit = {
    println(s"$label rows = ${df.count}")
    println(s"$label cols = ${df.columns.mkString(",")}")
    df.printSchema()
    df.show(5,truncate = false)
  }

  /**
   * Point d’entrée du programme BronzeCheck.
   * On y crée la SparkSession, on lit les différentes sources,
   * puis on affiche les informations obtenues.
   */

  def main(args : Array[String]) : Unit = {
    // création de la SparkSession via le builder commun
    val spark = SparkSessionBuilder.sparkSessionBuilder()
    spark.sparkContext.setLogLevel("WARN")  // réduit le bruit des logs

    // chemins vers les dossiers Bronze
    val root = "data/bronze"
    val bacPath = s"$root/bac/source/*.csv"
    val etabPath = s"$root/etablissements/source/*.csv"
    val acaPath = s"$root/academies/source/*csv"

    //pour le bac
    val dfBac = readCsv(spark, bacPath)
    info("[BAC]", dfBac)

    //Etablissement
    val dfEtab = readCsv(spark, etabPath)
    info("[ETABLISSEMENTS]", dfEtab)

    //Académies
    val dfAca = readCsv(spark, acaPath)
    info("[ACA]", dfAca)

    // fermeture propre de Spark
    spark.stop()
  }

}
