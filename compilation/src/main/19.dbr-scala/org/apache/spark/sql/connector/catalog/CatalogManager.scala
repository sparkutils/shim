/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.connector.catalog

import java.util.concurrent.atomic.AtomicReference

import scala.collection.mutable
import scala.util.Try

import org.apache.spark.internal.Logging
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.catalog.{SessionCatalog, TempVariableManager}
import org.apache.spark.sql.catalyst.catalog.SessionCatalog.SessionFunctionKind
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.util.StringUtils
import org.apache.spark.sql.connector.catalog.CatalogManager.SessionPathEntry
import org.apache.spark.sql.connector.catalog.transactions.Transaction
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf

/**
 * A thread-safe contract for managing [[CatalogPlugin]]s. Implementations resolve catalogs by
 * name and maintain the current catalog and namespace for a session.
 *
 * There are still many commands (e.g. ANALYZE TABLE) that do not support v2 catalog API. They
 * ignore the current catalog and blindly go to the v1 `SessionCatalog`. To avoid tracking current
 * namespace in both `SessionCatalog` and `CatalogManager`, implementations set/get the
 * current database of `SessionCatalog` when the current catalog is the session catalog.
 *
 * Two implementations exist: [[DefaultCatalogManager]] owns the mutable session state;
 * [[TransactionAwareCatalogManager]] wraps another manager and redirects catalog lookups to the
 * active transaction's catalog.
 */
// TODO: all commands should look up table from the current catalog. The `SessionCatalog` doesn't
//       need to track current database at all.
// Databricks uses a class: java.lang.IncompatibleClassChangeError: Found class org.apache.spark.sql.connector.catalog.CatalogManager, but interface was expected
private[sql] abstract class CatalogManager extends SQLConfHelper with Logging {

  // ---- Underlying state exposed by implementations ----
  def defaultSessionCatalog: CatalogPlugin
  def v1SessionCatalog: SessionCatalog
  def tempVariableManager: TempVariableManager

  // ---- Catalog access ----
  def catalog(name: String): CatalogPlugin
  private[sql] def v2SessionCatalog: CatalogPlugin
  def listCatalogs(pattern: Option[String]): Seq[String]
  def currentCatalog: CatalogPlugin
  def setCurrentCatalog(catalogName: String): Unit
  def isCatalogRegistered(name: String): Boolean = {
    try {
      catalog(name)
      true
    } catch {
      case _: CatalogNotFoundException => false
    }
  }

  // ---- Transactions ----
  def transaction: Option[Transaction] = None

  def withTransaction(transaction: Transaction): CatalogManager

  // ---- Namespace ----
  def currentNamespace: Array[String]
  def setCurrentNamespace(namespace: Array[String]): Unit

  // ---- Session path ----
  def sessionPathEntries: Option[Seq[SessionPathEntry]]
  def storedSessionPathEntries: Option[Seq[SessionPathEntry]]
  def confDefaultPathEntries: Option[Seq[SessionPathEntry]]
  def setSessionPath(entries: Seq[SessionPathEntry]): Unit
  def clearSessionPath(): Unit
  private[sql] def copySessionPathFrom(other: CatalogManager): Unit
  def currentPathString: String
  def sqlResolutionPathEntries(
                                pathDefaultCatalog: String,
                                pathDefaultNamespace: Seq[String],
                                expandCatalog: String,
                                expandNamespace: Seq[String]): Seq[Seq[String]]
  def sqlResolutionPathEntries(
                                currentCatalog: String,
                                currentNamespace: Seq[String]): Seq[Seq[String]]
  def isSystemSessionOnPath: Boolean
  def resolutionPathEntriesForAnalysis(
                                        pinnedEntries: Option[Seq[Seq[String]]],
                                        viewCatalogAndNamespace: Seq[String]): Seq[Seq[String]]
  def sessionFunctionKindsForUnqualifiedResolution(): Seq[SessionFunctionKind]

  // Reset the manager to its initial state. Only used in tests.
  private[sql] def reset(): Unit
}



private[sql] object CatalogManager extends Logging {

  val SESSION_CATALOG_NAME: String = "spark_catalog"
  val SYSTEM_CATALOG_NAME = "system"
  val SESSION_NAMESPACE = "session"
  val BUILTIN_NAMESPACE = "builtin"

  /**
   * For a view identifier's namespace (e.g. from Identifier.namespace()), returns the database
   * name to use with v1 TableIdentifier when the view is a session temp view.
   * - system.session (2 parts) -> Some("session") so SessionCatalog finds the local temp view
   * - session (1 part) -> Some("session")
   * - other non-empty namespace -> Some(namespace.head)
   * - empty -> None
   */
  def databaseForSessionQualifiedViewIdentifier(namespace: Seq[String]): Option[String] = {
    if (namespace.isEmpty) {
      None
    } else if (namespace.length == 2 &&
      namespace(0).equalsIgnoreCase(SYSTEM_CATALOG_NAME) &&
      namespace(1).equalsIgnoreCase(SESSION_NAMESPACE)) {
      Some(SESSION_NAMESPACE)
    } else {
      Some(namespace.head)
    }
  }

  /**
   * True only for fully qualified `system.session.view` (3 parts). Persistent catalog is never
   * consulted for this form; see [[isSessionQualifiedViewName]] for 2-part `session.view`.
   */
  def isFullyQualifiedSystemSessionViewName(nameParts: Seq[String]): Boolean = {
    nameParts.length == 3 &&
      nameParts(0).equalsIgnoreCase(SYSTEM_CATALOG_NAME) &&
      nameParts(1).equalsIgnoreCase(SESSION_NAMESPACE)
  }

  /**
   * True if the multipart name uses the session temp view namespace: two-part `session.view`
   * or three-part `system.session.view`. The two-part form can also denote a persistent relation
   * in schema `session`; resolution order is controlled by [[SQLConf#prioritizeSystemCatalog]].
   */
  def isSessionQualifiedViewName(nameParts: Seq[String]): Boolean = {
    (nameParts.length == 2 && nameParts.head.equalsIgnoreCase(SESSION_NAMESPACE)) ||
      isFullyQualifiedSystemSessionViewName(nameParts)
  }

  /** True if a SQL path entry is the well-known `system.session` entry (case-insensitive). */
  def isSystemSessionPathEntry(parts: Seq[String]): Boolean =
    parts.length == 2 &&
      parts.head.equalsIgnoreCase(SYSTEM_CATALOG_NAME) &&
      parts(1).equalsIgnoreCase(SESSION_NAMESPACE)

  /** True if a SQL path entry is the well-known `system.builtin` entry (case-insensitive). */
  def isSystemBuiltinPathEntry(parts: Seq[String]): Boolean =
    parts.length == 2 &&
      parts.head.equalsIgnoreCase(SYSTEM_CATALOG_NAME) &&
      parts(1).equalsIgnoreCase(BUILTIN_NAMESPACE)

  /**
   * True when `system.builtin` is the first entry of `pathEntries`. This is the path-shape
   * condition under which a built-in function found by an unqualified single-part name cannot be
   * shadowed by any earlier path entry -- the precise property the function-resolution built-in
   * fast-path relies on. Pure predicate over the path shape; callers decide how to use it.
   */
  def isBuiltinFirstOnPath(pathEntries: Seq[Seq[String]]): Boolean =
    pathEntries.headOption.exists(isSystemBuiltinPathEntry)

  /**
   * Extract `system.builtin` / `system.session` entries from a resolved PATH, mapped to
   * [[SessionCatalog.SessionFunctionKind]] in path order. Pure data conversion -- callers
   * decide whether and how to use this list.
   */
  def systemFunctionKindsFromPath(
                                   path: Seq[Seq[String]]): Seq[SessionCatalog.SessionFunctionKind] =
    path.flatMap { e =>
      if (isSystemBuiltinPathEntry(e)) Some(SessionCatalog.Builtin)
      else if (isSystemSessionPathEntry(e)) Some(SessionCatalog.Temp)
      else None
    }

  /**
   * A single entry in the session SQL path: either a literal schema
   * or the current-schema marker.
   */
  sealed trait SessionPathEntry {
    /** Resolve to concrete catalog + namespace parts. */
    def resolve(
                 currentCatalog: String,
                 currentNamespace: Seq[String]): Seq[String] = this match {
      case CurrentSchemaEntry =>
        if (currentNamespace.isEmpty) Seq(currentCatalog)
        else currentCatalog +: currentNamespace
      case LiteralPathEntry(parts) => parts
    }
  }

  /** Marker for CURRENT_SCHEMA / CURRENT_DATABASE: expands dynamically with USE SCHEMA. */
  case object CurrentSchemaEntry extends SessionPathEntry

  /** A fully qualified schema reference (catalog.namespace...). */
  case class LiteralPathEntry(parts: Seq[String]) extends SessionPathEntry

  /** Resolve all entries in a session path to concrete catalog + namespace parts. */
  def resolvePathEntries(
                          entries: Seq[SessionPathEntry],
                          currentCatalog: String,
                          currentNamespace: Seq[String]): Seq[Seq[String]] =
    entries.map(_.resolve(currentCatalog, currentNamespace))

  /**
   * Compute the resolved path entries to persist in view or SQL function metadata.
   * When PATH is enabled, resolves the stored session path (or falls back to the
   * legacy resolutionSearchPath). If `stripSession` is true, removes `system.session`
   * entries (persisted objects cannot reference temporary objects).
   */
  def pathEntriesForPersistence(
                                 catalogManager: CatalogManager,
                                 conf: SQLConf,
                                 stripSession: Boolean): Seq[Seq[String]] = {
    if (!conf.pathEnabled) return Seq.empty
    val currentCatalog = catalogManager.currentCatalog.name()
    val currentNamespace = catalogManager.currentNamespace.toSeq
    val entries = catalogManager.sessionPathEntries match {
      case Some(stored) =>
        resolvePathEntries(stored, currentCatalog, currentNamespace)
      case None =>
        val catalogPath =
          (currentCatalog +: currentNamespace).toSeq
        conf.resolutionSearchPath(catalogPath)
    }
    if (stripSession) {
      entries.filterNot(isSystemSessionPathEntry)
    } else {
      entries
    }
  }

  /** Serialize resolved path entries to JSON for storage in view/function properties. */
  def serializePathEntries(entries: Seq[Seq[String]]): String = {
    import org.json4s.JsonAST.{JArray, JString}
    import org.json4s.jackson.JsonMethods.compact
    compact(JArray(entries.map(parts =>
      JArray(parts.map(JString(_)).toList)).toList))
  }

  private def parsePathEntries(storedPathStr: String): Either[String, Seq[Seq[String]]] = {
    import org.json4s.JsonAST.{JArray, JString}
    import org.json4s.jackson.JsonMethods.parse

    Try(parse(storedPathStr)).toOption match {
      case Some(JArray(entries)) =>
        entries.foldLeft(Right(Seq.empty[Seq[String]]): Either[String, Seq[Seq[String]]]) {
          (acc, entry) =>
            acc.flatMap { collected =>
              entry match {
                case JArray(parts) =>
                  val strings = parts.collect { case JString(s) => s }
                  if (strings.size == parts.size) Right(collected :+ strings)
                  else Left("expected all array entry parts to be JSON strings")
                case _ =>
                  Left("expected each top-level array entry to be a JSON array")
              }
            }
        }
      case Some(_) =>
        Left("expected top-level JSON array")
      case None =>
        Left("failed to parse JSON payload")
    }
  }

  /**
   * Parse a stored frozen path string from view/function metadata.
   * Returns None if the payload is malformed.
   */
  def deserializePathEntries(storedPathStr: String): Option[Seq[Seq[String]]] = {
    parsePathEntries(storedPathStr) match {
      case Right(entries) => Some(entries)
      case Left(reason) =>
        logWarning(
          s"Invalid stored SQL path metadata: $reason. Raw payload: $storedPathStr")
        None
    }
  }

  /**
   * Parse stored frozen path metadata and fail analysis if malformed.
   */
  def deserializePathEntriesOrFail(
                                    storedPathStr: String,
                                    objectType: String,
                                    objectName: String): Seq[Seq[String]] = {
    parsePathEntries(storedPathStr) match {
      case Right(entries) => entries
      case Left(reason) =>
        throw new AnalysisException(
          message = s"Invalid stored SQL path metadata for $objectType '$objectName': " +
            s"$reason. Raw payload: $storedPathStr",
          line = None,
          startPosition = None,
          cause = None,
          errorClass = None,
          messageParameters = Map.empty,
          context = Array.empty)
    }
  }
}
