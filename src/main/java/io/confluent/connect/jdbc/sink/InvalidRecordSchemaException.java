/*
 * Copyright 2018 Confluent Inc.
 *
 * Licensed under the Confluent Community License (the "License"); you may not use
 * this file except in compliance with the License.  You may obtain a copy of the
 * License at
 *
 * http://www.confluent.io/confluent-community-license
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OF ANY KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations under the License.
 */

package io.confluent.connect.jdbc.sink;

import org.apache.kafka.connect.errors.ConnectException;

/**
 * A single record does not fit the configured primary key mode, e.g. it lacks one of the configured
 * {@code pk.fields}. Kept apart from a plain {@link ConnectException}, which also signals failures
 * that are not the record's fault (such as the database being unreachable), so only the former is
 * sent to the errant record reporter.
 */
public class InvalidRecordSchemaException extends ConnectException {

  public InvalidRecordSchemaException(String reason) {
    super(reason);
  }

  public InvalidRecordSchemaException(String reason, Throwable throwable) {
    super(reason, throwable);
  }
}
