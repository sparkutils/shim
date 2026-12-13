package com.sparkutils.shim.expressions

import org.apache.spark.sql.catalyst.expressions.{Expression, HigherOrderFunction, Nondeterministic, LambdaFunction => SLambdaFunction, Unevaluable}
import org.apache.spark.sql.types.DataType

// DBR 15.4 added nonVolatile, but using Nondeterministic fails on OSS <3.4, keeping separate for easier upgrading
trait Volatile extends Expression {

  override def nonVolatile: Boolean = false
}

// DBR 15.4 added nonVolatile
trait NondeterministicLike extends Nondeterministic {

  override def nonVolatile: Boolean = false
}

// SPARK-41049 is backported
trait StatefulLike extends NondeterministicLike {
  /**
   * Return a fresh uninitialized copy of the stateful expression.
   */
  def freshCopy(): StatefulLike
  override def stateful: Boolean = true
}

trait HigherOrderFunctionLike extends HigherOrderFunction {
  override def bind(f: (Expression, Seq[(DataType, Boolean)]) => SLambdaFunction): HigherOrderFunction =
    bindInternal(f)

  protected def bindInternal(f: (Expression, Seq[(DataType, Boolean)]) => SLambdaFunction): HigherOrderFunction
}

/**
 * 2.4 and 3.0 version doesn't have foldable as false so the optimiser tries to fold, we need Unevaluable for 14.4
 */
trait FoldableUnevaluable extends Unevaluable {
}


// dropped in 4.0
trait NullIntolerant extends org.apache.spark.sql.catalyst.expressions.NullIntolerant