/* Copyright (c) 2020 vesoft inc. All rights reserved.
 *
 * This source code is licensed under Apache 2.0 License.
 */

package com.vesoft.nebula.connector.nebula

import com.vesoft.nebula.client.graph.NebulaPoolConfig
import com.vesoft.nebula.client.graph.data.{
  CASignedSSLParam,
  HostAddress,
  ResultSet,
  SelfSignedSSLParam
}
import com.vesoft.nebula.client.graph.net.{NebulaPool, Session}
import com.vesoft.nebula.connector.Address
import com.vesoft.nebula.connector.exception.GraphConnectException
import com.vesoft.nebula.connector.ssl.{CASSLSignParams, SSLSignType, SelfSSLSignParams}
import org.apache.log4j.Logger

import scala.collection.JavaConverters._

/**
  * GraphProvider for Nebula Graph Service
  */
class GraphProvider(addresses: List[Address],
                    user: String,
                    password: String,
                    timeout: Int,
                    enableSSL: Boolean = false,
                    sslSignType: String = null,
                    caSignParam: CASSLSignParams = null,
                    selfSignParam: SelfSSLSignParams = null)
    extends AutoCloseable
    with Serializable {
  @transient private[this] lazy val LOG = Logger.getLogger(this.getClass)

  @transient val nebulaPoolConfig = new NebulaPoolConfig

  @transient val pool: NebulaPool = new NebulaPool
  @transient private var graphSession: Session = _
  @transient private var currentSpace: Option[String] = Option.empty
  val address                     = addresses.map { case (host, port) => new HostAddress(host, port) }
  nebulaPoolConfig.setMaxConnSize(1)
  nebulaPoolConfig.setTimeout(timeout)

  if (enableSSL) {
    nebulaPoolConfig.setEnableSsl(enableSSL)
    SSLSignType.withName(sslSignType) match {
      case SSLSignType.CA =>
        nebulaPoolConfig.setSslParam(
          new CASignedSSLParam(caSignParam.caCrtFilePath,
                               caSignParam.crtFilePath,
                               caSignParam.keyFilePath))
      case SSLSignType.SELF =>
        nebulaPoolConfig.setSslParam(
          new SelfSignedSSLParam(selfSignParam.crtFilePath,
                                 selfSignParam.keyFilePath,
                                 selfSignParam.password))
      case _ => throw new IllegalArgumentException("ssl sign type is not supported")
    }
  }
  val randAddr = scala.util.Random.shuffle(address)
  pool.init(randAddr.asJava, nebulaPoolConfig)

  private def session: Session = {
    if (graphSession == null) {
      graphSession = pool.getSession(user, password, true)
    }
    graphSession
  }

  /**
    * release session
    */
  def releaseGraphClient(): Unit = {
    if (graphSession != null) {
      try {
        graphSession.release()
      } catch {
        case e: Throwable =>
          LOG.warn(s"release graph session failed: ${e.getMessage}")
      } finally {
        graphSession = null
      }
    }
  }

  override def close(): Unit = {
    releaseGraphClient()
    pool.close()
  }

  /**
    * switch space
    *
    * @param user
    * @param password
    * @param space
    * @return if execute succeed
    */
  def switchSpace(space: String): Boolean = {
    val switchStatment = s"use $space"
    LOG.info(s"switch space $space")
    val result = submit(switchStatment)
    if (!result.isSucceeded) {
      LOG.error(s"switch space $space failed, ${result.getErrorMessage}")
      throw new RuntimeException(s"switch space $space failed, ${result.getErrorMessage}")
    }
    currentSpace = Option(space)
    true
  }

  private def reconnectSession(): Option[ResultSet] = {
    LOG.warn("graph session is invalid, reconnect and retry statement")
    releaseGraphClient()
    graphSession = pool.getSession(user, password, true)
    currentSpace
      .map(space => graphSession.execute(s"use $space"))
      .filter(result => !result.isSucceeded)
  }

  private def isSessionInvalid(errorMessage: String): Boolean = {
    if (errorMessage == null) {
      return false
    }
    val msg = errorMessage.toLowerCase
    msg.contains("session") && (msg.contains("not found") || msg.contains("invalid"))
  }

  /**
    * execute the statement
    *
    * @param statement insert tag/edge statement
    * @return execute result
    */
  def submit(statement: String): ResultSet = {
    try {
      val result = session.execute(statement)
      if (!result.isSucceeded && isSessionInvalid(result.getErrorMessage)) {
        reconnectSession().getOrElse(session.execute(statement))
      } else {
        result
      }
    } catch {
      case e: Throwable if isSessionInvalid(e.getMessage) =>
        reconnectSession().getOrElse(session.execute(statement))
    }
  }
}
