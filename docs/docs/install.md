---
title: Installation
nav_order: 2
---

# Installation

## Python

```python
pip install hnswlib-spark=={{ site.version_py }}
```

## JVM

{% tabs jvm-install %}

{% tab jvm-install sbt %}
```scala

// for spark 3.4.x
libraryDependencies += "com.github.jelmerk" %% "hnswlib-spark_3_4" % "{{ site.version_jvm }}"

// for spark 3.5.x
libraryDependencies += "com.github.jelmerk" %% "hnswlib-spark_3_5" % "{{ site.version_jvm }}"

// for spark 4.0.x
libraryDependencies += "com.github.jelmerk" %% "hnswlib-spark_4_0" % "{{ site.version_jvm }}"

// for spark 4.1.x
libraryDependencies += "com.github.jelmerk" %% "hnswlib-spark_4_1" % "{{ site.version_jvm }}"

// for spark 4.2.x
libraryDependencies += "com.github.jelmerk" %% "hnswlib-spark_4_2" % "{{ site.version_jvm }}"

// for spark 4.3.x
libraryDependencies += "com.github.jelmerk" %% "hnswlib-spark_4_3" % "{{ site.version_jvm }}"
```
{% endtab %}

{% tab jvm-install maven %}
```xml

<properties>
    <scala.binary.version>2.13</scala.binary.version>
</properties>

<dependencies>

   <!-- for spark 3.4.x -->
   <dependency>
      <groupId>com.github.jelmerk</groupId>
      <artifactId>hnswlib-spark_3_4_${scala.binary.version}</artifactId>
      <version>{{ site.version_jvm }}</version>
   </dependency>

    <!-- for spark 3.5.x -->
    <dependency>
        <groupId>com.github.jelmerk</groupId>
        <artifactId>hnswlib-spark_3_5_${scala.binary.version}</artifactId>
        <version>{{ site.version_jvm }}</version>
    </dependency>

    <!-- for spark 4.0.x -->
    <dependency>
        <groupId>com.github.jelmerk</groupId>
        <artifactId>hnswlib-spark_4_0_${scala.binary.version}</artifactId>
        <version>{{ site.version_jvm }}</version>
    </dependency>

    <!-- for spark 4.1.x -->
    <dependency>
        <groupId>com.github.jelmerk</groupId>
        <artifactId>hnswlib-spark_4_1_${scala.binary.version}</artifactId>
        <version>{{ site.version_jvm }}</version>
    </dependency>

    <!-- for spark 4.2.x -->
    <dependency>
        <groupId>com.github.jelmerk</groupId>
        <artifactId>hnswlib-spark_4_2_${scala.binary.version}</artifactId>
        <version>{{ site.version_jvm }}</version>
    </dependency>

    <!-- for spark 4.3.x -->
    <dependency>
        <groupId>com.github.jelmerk</groupId>
        <artifactId>hnswlib-spark_4_3_${scala.binary.version}</artifactId>
        <version>{{ site.version_jvm }}</version>
    </dependency>
</dependencies>
```
{% endtab %}

{% tab jvm-install gradle %}
```gradle
ext.scalaBinaryVersion = '2.13'

dependencies {
    // for spark 3.4.x 
    implementation("com.github.jelmerk:hnswlib-spark_3_4_$scalaBinaryVersion:{{ site.version_jvm }}")
    // for spark 3.5.x
    implementation("com.github.jelmerk:hnswlib-spark_3_5_$scalaBinaryVersion:{{ site.version_jvm }}")
    // for spark 4.0.x
    implementation("com.github.jelmerk:hnswlib-spark_4_0_$scalaBinaryVersion:{{ site.version_jvm }}")
    // for spark 4.1.x
    implementation("com.github.jelmerk:hnswlib-spark_4_1_$scalaBinaryVersion:{{ site.version_jvm }}")
    // for spark 4.2.x
    implementation("com.github.jelmerk:hnswlib-spark_4_2_$scalaBinaryVersion:{{ site.version_jvm }}")
    // for spark 4.3.x
    implementation("com.github.jelmerk:hnswlib-spark_4_3_$scalaBinaryVersion:{{ site.version_jvm }}")
    
}
```
{% endtab %}

{% endtabs %}

## Databricks

1. Create a cluster in dedicated access mode if you don’t have one already. Clusters in standard access mode and
   serverless compute run on Spark Connect, which hnswlib spark does not support, see
   [Spark Connect]({{ site.baseurl }}{% link docs/user_guide/deployment.md %}#spark-connect)

2. In Libraries tab inside your cluster go to Install New -> Maven -> Coordinates and enter the coordinates that
   match the Spark and Scala version of your Databricks runtime:

   for DBR 13.3 LTS (Spark 3.4, Scala 2.12):
   ```
   com.github.jelmerk:hnswlib-spark_3_4_2.12:{{ site.version_jvm }}
   ```

   for DBR 14.3 LTS, 15.4 LTS and the Scala 2.12 variant of 16.4 LTS (Spark 3.5, Scala 2.12):
   ```
   com.github.jelmerk:hnswlib-spark_3_5_2.12:{{ site.version_jvm }}
   ```

   for the Scala 2.13 variant of DBR 16.4 LTS (Spark 3.5, Scala 2.13):
   ```
   com.github.jelmerk:hnswlib-spark_3_5_2.13:{{ site.version_jvm }}
   ```

   for DBR 17.3 LTS (Spark 4.0, Scala 2.13):
   ```
   com.github.jelmerk:hnswlib-spark_4_0_2.13:{{ site.version_jvm }}
   ```

   for DBR 18 LTS (Spark 4.1, Scala 2.13):
   ```
   com.github.jelmerk:hnswlib-spark_4_1_2.13:{{ site.version_jvm }}
   ```

   for DBR 19 (Spark 4.2, Scala 2.13):
   ```
   com.github.jelmerk:hnswlib-spark_4_2_2.13:{{ site.version_jvm }}
   ```

   then press install

3. Optionally add the following cluster settings for faster searches

   Advanced Options -> Spark -> Environment variables:
   ```
   JNAME=zulu17-ca-amd64
   ```

   Advanced Options -> Spark -> Spark config
   ```
   spark.executor.extraJavaOptions --add-modules jdk.incubator.vector
   ```
   
Now you can attach your notebook to the cluster and use Hnswlib spark!

## Spark shell

```bash
# for spark 3.4.x`
spark-shell --packages 'com.github.jelmerk:hnswlib-spark_3_4_2.12:{{ site.version_jvm }}'

# for spark 3.5.x`
spark-shell --packages 'com.github.jelmerk:hnswlib-spark_3_5_2.12:{{ site.version_jvm }}'

# for spark 4.0.x`
spark-shell --packages 'com.github.jelmerk:hnswlib-spark_4_0_2.13:{{ site.version_jvm }}'

# for spark 4.1.x
spark-shell --packages 'com.github.jelmerk:hnswlib-spark_4_1_2.13:{{ site.version_jvm }}'

# for spark 4.2.x
spark-shell --packages 'com.github.jelmerk:hnswlib-spark_4_2_2.13:{{ site.version_jvm }}'

# for spark 4.3.x
spark-shell --packages 'com.github.jelmerk:hnswlib-spark_4_3_2.13:{{ site.version_jvm }}'
```

## Pyspark shell

```bash
# for spark 3.4.x   
pyspark --packages 'com.github.jelmerk:hnswlib-spark_3_4_2.12:{{ site.version_jvm }}'

# for spark 3.5.x and scala 2.12,  
pyspark --packages 'com.github.jelmerk:hnswlib-spark_3_5_2.12:{{ site.version_jvm }}'

# for spark 4.0.x  
pyspark --packages 'com.github.jelmerk:hnswlib-spark_4_0_2.13:{{ site.version_jvm }}'

# for spark 4.1.x
pyspark --packages 'com.github.jelmerk:hnswlib-spark_4_1_2.13:{{ site.version_jvm }}'

# for spark 4.2.x
pyspark --packages 'com.github.jelmerk:hnswlib-spark_4_2_2.13:{{ site.version_jvm }}'

# for spark 4.3.x
pyspark --packages 'com.github.jelmerk:hnswlib-spark_4_3_2.13:{{ site.version_jvm }}'
```