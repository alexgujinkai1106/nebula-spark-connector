/* Copyright (c) 2022 vesoft inc. All rights reserved.
 *
 * This source code is licensed under Apache 2.0 License.
 */

package com.vesoft.nebula.connector

import com.vesoft.nebula.connector.nebula.MetaProvider
import com.vesoft.nebula.connector.ssl.{CASSLSignParams, SelfSSLSignParams}
import com.vesoft.nebula.connector.utils.{AddressCheckUtil, Validations}
import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap
import org.apache.spark.sql.connector.catalog._
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import java.util
import scala.collection.JavaConverters._
import scala.collection.mutable.ListBuffer

class NebulaCatalog extends TableCatalog with SupportsNamespaces {

  Validations.validateSparkVersion("3.*")

  private var catalogName: String                  = _
  private var catalogOptions: CaseInsensitiveStringMap = _

  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = {
    catalogName = name
    catalogOptions = options
  }

  override def name(): String = catalogName

  override def listTables(namespace: Array[String]): Array[Identifier] = {
    val (space, tableType) = parseNamespace(namespace)
    withMetaProvider { metaProvider =>
      tableType match {
        case Some(DataTypeEnum.VERTEX) =>
          metaProvider.client
            .getTags(space)
            .asScala
            .map(tag => Identifier.of(namespace, new String(tag.getTag_name)))
            .toArray
        case Some(DataTypeEnum.EDGE) =>
          metaProvider.client
            .getEdges(space)
            .asScala
            .map(edge => Identifier.of(namespace, new String(edge.getEdge_name)))
            .toArray
        case Some(other) =>
          throw new IllegalArgumentException(s"Unsupported Nebula table type: ${other.toString}")
        case None =>
          val tags = metaProvider.client
            .getTags(space)
            .asScala
            .map(tag => Identifier.of(namespace, new String(tag.getTag_name)))
          val edges = metaProvider.client
            .getEdges(space)
            .asScala
            .map(edge => Identifier.of(namespace, new String(edge.getEdge_name)))
          (tags ++ edges).toArray
      }
    }
  }

  override def loadTable(ident: Identifier): Table = {
    val (space, tableType) = parseNamespace(ident.namespace())
    withMetaProvider { metaProvider =>
      val dataType = tableType.getOrElse {
        val resolvedType = metaProvider.getLabelType(space, ident.name())
        if (resolvedType == null) {
          throw new IllegalArgumentException(s"Table ${ident.toString} does not exist")
        }
        resolvedType
      }
      val partitionNumber =
        getOption(NebulaOptions.PARTITION_NUMBER).getOrElse(
          metaProvider.getPartitionNumber(space).toString)
      val nebulaOptions = new NebulaOptions(
        CaseInsensitiveMap(
          buildTableOptions(space, ident.name(), dataType.toString, partitionNumber)))
      val schema = NebulaUtils.getSchema(nebulaOptions)
      new NebulaTable(schema, nebulaOptions)
    }
  }

  override def createTable(ident: Identifier,
                           schema: StructType,
                           partitions: Array[Transform],
                           properties: util.Map[String, String]): Table =
    throw new UnsupportedOperationException("Create Nebula Graph schema through Spark catalog is not supported")

  override def alterTable(ident: Identifier, changes: TableChange*): Table =
    throw new UnsupportedOperationException("Alter Nebula Graph schema through Spark catalog is not supported")

  override def dropTable(ident: Identifier): Boolean =
    throw new UnsupportedOperationException("Drop Nebula Graph schema through Spark catalog is not supported")

  override def renameTable(oldIdent: Identifier, newIdent: Identifier): Unit =
    throw new UnsupportedOperationException("Rename Nebula Graph schema through Spark catalog is not supported")

  override def listNamespaces(): Array[Array[String]] =
    withMetaProvider { metaProvider =>
      metaProvider.client
        .getSpaces()
        .asScala
        .map(space => Array(new String(space.getName)))
        .toArray
    }

  override def listNamespaces(namespace: Array[String]): Array[Array[String]] = {
    val (space, tableType) = parseNamespace(namespace)
    tableType match {
      case None if space.nonEmpty =>
        Array(Array(space, NebulaCatalog.VERTEX_NAMESPACE), Array(space, NebulaCatalog.EDGE_NAMESPACE))
      case _ => Array.empty
    }
  }

  override def loadNamespaceMetadata(namespace: Array[String]): util.Map[String, String] = {
    val (space, _) = parseNamespace(namespace)
    withMetaProvider { metaProvider =>
      metaProvider.client.getSpace(space)
      Map(NebulaOptions.SPACE_NAME -> space).asJava
    }
  }

  override def createNamespace(namespace: Array[String], metadata: util.Map[String, String]): Unit =
    throw new UnsupportedOperationException("Create Nebula Graph space through Spark catalog is not supported")

  override def alterNamespace(namespace: Array[String], changes: NamespaceChange*): Unit =
    throw new UnsupportedOperationException("Alter Nebula Graph space through Spark catalog is not supported")

  override def dropNamespace(namespace: Array[String]): Boolean =
    throw new UnsupportedOperationException("Drop Nebula Graph space through Spark catalog is not supported")

  private def buildTableOptions(space: String,
                                label: String,
                                dataType: String,
                                partitionNumber: String): Map[String, String] = {
    val tableOptions = new ListBuffer[(String, String)]
    tableOptions.append(NebulaOptions.OPERATE_TYPE -> OperaType.SQL.toString)
    tableOptions.append(NebulaOptions.VERTEX_FIELD -> getOption(NebulaOptions.VERTEX_FIELD).getOrElse("_vertexId"))
    tableOptions.append(NebulaOptions.VID_POLICY -> getOption(NebulaOptions.VID_POLICY).getOrElse(""))
    tableOptions.append(NebulaOptions.SRC_VERTEX_FIELD -> getOption(NebulaOptions.SRC_VERTEX_FIELD).getOrElse("_srcId"))
    tableOptions.append(NebulaOptions.DST_VERTEX_FIELD -> getOption(NebulaOptions.DST_VERTEX_FIELD).getOrElse("_dstId"))
    tableOptions.append(NebulaOptions.RANK_FIELD -> getOption(NebulaOptions.RANK_FIELD).getOrElse("_rank"))
    tableOptions.append(NebulaOptions.SRC_POLICY -> getOption(NebulaOptions.SRC_POLICY).getOrElse(""))
    tableOptions.append(NebulaOptions.DST_POLICY -> getOption(NebulaOptions.DST_POLICY).getOrElse(""))
    tableOptions.append(NebulaOptions.TYPE -> dataType)
    tableOptions.append(NebulaOptions.SPACE_NAME -> space)
    tableOptions.append(NebulaOptions.LABEL -> label)
    tableOptions.append(NebulaOptions.RETURN_COLS -> getOption(NebulaOptions.RETURN_COLS).getOrElse(""))
    tableOptions.append(NebulaOptions.NO_COLUMN -> getOption(NebulaOptions.NO_COLUMN).getOrElse("false"))
    tableOptions.append(NebulaOptions.PARTITION_NUMBER -> partitionNumber)
    catalogOptions.asCaseSensitiveMap().asScala.foreach {
      case (key, value) => tableOptions.append((key, value))
    }
    tableOptions.toMap
  }

  private def parseNamespace(namespace: Array[String]): (String, Option[DataTypeEnum.Value]) = {
    namespace match {
      case Array() =>
        (getOption(NebulaOptions.SPACE_NAME)
          .getOrElse(throw new IllegalArgumentException("Nebula catalog namespace is required")),
         None)
      case Array(space) =>
        (space, None)
      case Array(space, tableType) =>
        tableType.toLowerCase match {
          case NebulaCatalog.VERTEX_NAMESPACE | NebulaCatalog.TAG_NAMESPACE =>
            (space, Some(DataTypeEnum.VERTEX))
          case NebulaCatalog.EDGE_NAMESPACE =>
            (space, Some(DataTypeEnum.EDGE))
          case _ =>
            throw new IllegalArgumentException(
              s"Unsupported Nebula catalog namespace: ${namespace.mkString(".")}")
        }
      case _ =>
        throw new IllegalArgumentException(
          s"Unsupported Nebula catalog namespace: ${namespace.mkString(".")}")
    }
  }

  private def withMetaProvider[T](f: MetaProvider => T): T = {
    val metaProvider = createMetaProvider()
    try {
      f(metaProvider)
    } finally {
      metaProvider.close()
    }
  }

  private def createMetaProvider(): MetaProvider =
    new MetaProvider(
      getMetaAddress,
      getOption(NebulaOptions.TIMEOUT).getOrElse(NebulaOptions.DEFAULT_CONNECTION_TIMEOUT.toString).toInt,
      getOption(NebulaOptions.CONNECTION_RETRY)
        .getOrElse(NebulaOptions.DEFAULT_CONNECTION_RETRY.toString)
        .toInt,
      getOption(NebulaOptions.EXECUTION_RETRY)
        .getOrElse(NebulaOptions.DEFAULT_EXECUTION_RETRY.toString)
        .toInt,
      getOption(NebulaOptions.ENABLE_META_SSL)
        .getOrElse(NebulaOptions.DEFAULT_ENABLE_META_SSL.toString)
        .toBoolean,
      getOption(NebulaOptions.SSL_SIGN_TYPE).orNull,
      getCaSignParam.orNull,
      getSelfSignParam.orNull
    )

  private def getMetaAddress: List[Address] = {
    val metaAddress = getOption(NebulaOptions.META_ADDRESS)
      .getOrElse(throw new IllegalArgumentException(s"Option '${NebulaOptions.META_ADDRESS}' is required"))
    metaAddress.split(",").map { hostPort =>
      val address = AddressCheckUtil.getAddressFromString(hostPort)
      (address._1, address._2)
    }.toList
  }

  private def getCaSignParam: Option[CASSLSignParams] =
    getOption(NebulaOptions.CA_SIGN_PARAM).map { value =>
      val params = value.split(",")
      new CASSLSignParams(params(0), params(1), params(2))
    }

  private def getSelfSignParam: Option[SelfSSLSignParams] =
    getOption(NebulaOptions.SELF_SIGN_PARAM).map { value =>
      val params = value.split(",")
      new SelfSSLSignParams(params(0), params(1), params(2))
    }

  private def getOption(key: String): Option[String] = {
    val value = catalogOptions.get(key)
    if (value == null) None else Some(value)
  }
}

object NebulaCatalog {
  val VERTEX_NAMESPACE = "vertex"
  val TAG_NAMESPACE    = "tag"
  val EDGE_NAMESPACE   = "edge"
}
