    package fr.valeuriad.data

    import com.typesafe.config.ConfigFactory
    import fr.valeuriad.data.common.SparkSessionBuilder
    import org.apache.spark.sql.expressions.Window
    import org.apache.spark.sql.functions._
    import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}

    /**
     * Construction de la zone Gold.
     * Ici on passe du Silver (données propres et structurées)
     * à des indicateurs métiers exploitables directement dans un dashboard.
     *
     * Objectif Gold 1 : nombre d'établissements par type / académie / région
     * Objectif Gold 2 : pourcentage de réussite au Bac (académie + national)
     *
     * On écrit ensuite les résultats dans PostgreSQL.
     */

    object GoldBuilder {

      // Infos de connexion Postgres
      private lazy val config = ConfigFactory.load("application.conf")
      private lazy val dbConfig = config.getConfig("tp-spark.db")

      // Infos de connexion Postgres
      private lazy val pgUrl = dbConfig.getString("url")
      private lazy val pgSchema = dbConfig.getString("schema")

      // Propriétés JDBC Postgres
      private lazy val pgProperties: java.util.Properties = {
        val props = new java.util.Properties()
        props.setProperty("currentSchema", pgSchema)
        props.setProperty("user", dbConfig.getString("user"))
        props.setProperty("password", dbConfig.getString("password"))
        props.setProperty("driver", "org.postgresql.Driver")
        props
      }

      /**
       * Lecture d'un parquet (Silver).
       * Pas de logique particulière, juste un raccourci.
       */

      private def readParquet(spark: SparkSession, path: String): DataFrame =
        spark.read.parquet(path)

      /**
       * Fonction utilitaire pour envoyer un DataFrame vers Postgres.
       * On écrase systématiquement (Overwrite) pour garder une version propre.
       */

      private def writeToPostgres(df: DataFrame, tableName: String): Unit = {
        val fullTableName = s""""$pgSchema"."$tableName""""
        println(s"Writing data to Postgres table: $fullTableName")

        df.write
          .mode(SaveMode.Overwrite)
          .jdbc(pgUrl, fullTableName, pgProperties)
      }

      def main(args: Array[String]): Unit = {
        val spark = SparkSessionBuilder.sparkSessionBuilder()
        spark.sparkContext.setLogLevel("WARN")
        println("Spark session started for Gold layer build.")

        val silverRoot = "data/silver"
        val silverBacPath = s"$silverRoot/bac"
        val silverEtabPath = s"$silverRoot/etablissements"

        val dfBacSilver = readParquet(spark, silverBacPath)
        val dfEtabSilver = readParquet(spark, silverEtabPath)

        // --- Objectif Gold 1: Nombre d'établissements par type et région ---

        // On garde CE calcul, qui est le bon
        val dfGold1 = dfEtabSilver
          .groupBy("libelle_aca", "code_academie", "code_region_2016", "type_etablissement_siege")
          .agg(count("*").as("nombre_etablissement"))
          .select(
            col("libelle_aca").as("Libelle_Aca"),
            col("code_academie"),
            col("code_region_2016"),
            col("type_etablissement_siege").as("type de l'établissement siège"), // Renommage
            col("nombre_etablissement")
          )


        println("Schema Objectif Gold 1 (Etablissements):")
        // On utilise le bon DataFrame : dfGold1
        dfGold1.printSchema()


        // --- Objectif Gold 2: Pourcentage de réussite au Bac ---

        val dfBacAgg = dfBacSilver
          .filter(trim(upper(col("Voie"))) === "BAC GENERAL")
          .groupBy("libelle_aca", "code_academie", "code_region_2016", "Session", "Sexe")
          .agg(
            sum("Nombre d'admis totaux").as("total_admis_groupe"),
            sum("Nombre de présents").as("total_presents_groupe")
          )
          // *** AJOUT D'UN FILTRE pour éviter la division par zéro si total_presents_groupe = 0 ***
          .filter(col("total_presents_groupe") > 0)
          .withColumn("pourcentage_reussite",
            (col("total_admis_groupe") / col("total_presents_groupe")) * 100
          )

        val wAcaAnnee = Window.partitionBy("libelle_aca", "Session")
        val wNatAnneeGenre = Window.partitionBy("Session", "Sexe")
        val wNatAnnee = Window.partitionBy("Session")


        val dfGoldBac = dfBacAgg
          // Calcul 1: % réussite académie, tous genres
          .withColumn("total_admis_aca_annee", sum("total_admis_groupe").over(wAcaAnnee))
          .withColumn("total_presents_aca_annee", sum("total_presents_groupe").over(wAcaAnnee))
          // Calcul 2: % réussite national, même genre
          .withColumn("total_admis_nat_annee_genre", sum("total_admis_groupe").over(wNatAnneeGenre))
          .withColumn("total_presents_nat_annee_genre", sum("total_presents_groupe").over(wNatAnneeGenre))
          // Calcul 3: % réussite national, tous genres
          .withColumn("total_admis_nat_annee", sum("total_admis_groupe").over(wNatAnnee))
          .withColumn("total_presents_nat_annee", sum("total_presents_groupe").over(wNatAnnee))

          // Calcul final des pourcentages
          // *** AJOUT DE FILTRES pour éviter les divisions par zéro sur les fenêtres ***
          .withColumn("pct_reussite_aca_annee_tous_genres",
            when(col("total_presents_aca_annee") > 0, (col("total_admis_aca_annee") / col("total_presents_aca_annee")) * 100).otherwise(null))
          .withColumn("pct_reussite_nat_annee_genre",
            when(col("total_presents_nat_annee_genre") > 0, (col("total_admis_nat_annee_genre") / col("total_presents_nat_annee_genre")) * 100).otherwise(null))
          .withColumn("pct_reussite_nat_annee_tous_genres",
            when(col("total_presents_nat_annee") > 0, (col("total_admis_nat_annee") / col("total_presents_nat_annee")) * 100).otherwise(null))

          // 4. Sélection finale et renommage
          .withColumnRenamed("libelle_aca", "Libelle_Aca")
          .withColumnRenamed("Sexe", "Genre")
          .select(
            "Libelle_Aca", "code_academie", "code_region_2016", "Session", "Genre",
            "pourcentage_reussite",
            "pct_reussite_aca_annee_tous_genres",
            "pct_reussite_nat_annee_genre",
            "pct_reussite_nat_annee_tous_genres"
          )

        println("Schema Objectif Gold 2 (Bac):")
        dfGoldBac.printSchema()

        // Étape 4: Écrire les 2 DataFrames Gold sur Postgres
        // On utilise le bon DataFrame : dfGold1
        writeToPostgres(dfGold1, "gold_etablissements_par_region")
        writeToPostgres(dfGoldBac, "gold_reussite_bac_par_academie")

        println("Gold layer build complete. Data written to Postgres.")
        spark.stop()

      }

    }