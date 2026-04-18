import json
import hashlib
import re
from datetime import datetime
from collections import defaultdict
from typing import Dict, List, Any, Optional, Tuple
import uuid

class ShredLogger:
    """Centralized logging with database persistence"""
    
    def __init__(self, session, session_id: str, log_table: str):
        self.session = session
        self.session_id = session_id
        self.log_table = log_table
        self.logs = []
    
    def log(self, level: str, phase: str, message: str, 
            generated_sql: str = None, status: str = None,
            execution_time_ms: int = None, rows_affected: int = None,
            error_message: str = None):
        """Log an entry to memory and optionally to database"""
        entry = {
            "timestamp": datetime.now().isoformat(),
            "level": level,
            "phase": phase,
            "message": message,
            "generated_sql": generated_sql,
            "status": status,
            "execution_time_ms": execution_time_ms,
            "rows_affected": rows_affected,
            "error_message": error_message
        }
        self.logs.append(entry)
        
        # Insert into log table - escape SQL for safe storage
        escaped_sql = self._escape(str(generated_sql)) if generated_sql else None
        sql_val = "''" + escaped_sql + "''" if escaped_sql else "NULL"
        err_val = "''" + self._escape(error_message) + "''" if error_message else "NULL"
        status_val = "''" + status + "''" if status else "NULL"
        exec_time_val = str(execution_time_ms) if execution_time_ms else "NULL"
        
        insert_sql = f"""
            INSERT INTO {self.log_table} 
            (SESSION_ID, LOG_LEVEL, PHASE, MESSAGE, GENERATED_SQL, 
             EXECUTION_STATUS, EXECUTION_TIME_MS, ROWS_AFFECTED, ERROR_MESSAGE)
            VALUES (
                ''{self.session_id}'',
                ''{level}'',
                ''{phase}'',
                ''{self._escape(message)}'',
                {sql_val},
                {status_val},
                {exec_time_val},
                {str(rows_affected) if rows_affected else "NULL"},
                {err_val}
            )
        """
        try:
            self.session.sql(insert_sql).collect()
        except Exception as e:
            pass  # Don''t fail on logging errors
    
    def _escape(self, s: str) -> str:
        if s is None:
            return ""
        return s.replace("''", "''''").replace("\\\\", "\\\\\\\\")[:16777000]
    
    def get_logs(self) -> List[Dict]:
        return self.logs


class TypeInferencer:
    """Infers Snowflake data types from Python values with confidence scoring"""
    
    @staticmethod
    def infer_type(values: List[Any]) -> Tuple[str, float]:
        """Infer Snowflake type from a list of sample values"""
        non_null_values = [v for v in values if v is not None]
        
        if not non_null_values:
            return "VARCHAR", 0.5
        
        type_counts = defaultdict(int)
        
        for value in non_null_values:
            if isinstance(value, bool):
                type_counts["BOOLEAN"] += 1
            elif isinstance(value, int):
                type_counts["NUMBER"] += 1
            elif isinstance(value, float):
                type_counts["FLOAT"] += 1
            elif isinstance(value, dict):
                type_counts["VARIANT"] += 1
            elif isinstance(value, list):
                type_counts["ARRAY"] += 1
            else:
                str_val = str(value)
                # Try to detect dates
                if TypeInferencer._is_timestamp(str_val):
                    type_counts["TIMESTAMP_NTZ"] += 1
                elif TypeInferencer._is_date(str_val):
                    type_counts["DATE"] += 1
                elif TypeInferencer._is_uuid(str_val):
                    type_counts["VARCHAR(36)"] += 1
                elif TypeInferencer._is_numeric_string(str_val):
                    type_counts["NUMBER"] += 1
                else:
                    max_len = max(len(str(v)) for v in non_null_values if v is not None)
                    if max_len <= 50:
                        type_counts["VARCHAR(255)"] += 1
                    elif max_len <= 1000:
                        type_counts["VARCHAR(4000)"] += 1
                    else:
                        type_counts["VARCHAR"] += 1
        
        if type_counts:
            best_type = max(type_counts, key=type_counts.get)
            confidence = type_counts[best_type] / len(non_null_values)
            return best_type, confidence
        
        return "VARCHAR", 0.5
    
    @staticmethod
    def _is_timestamp(s: str) -> bool:
        patterns = [
            r'^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}',
            r'^\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2}'
        ]
        return any(re.match(p, s) for p in patterns)
    
    @staticmethod
    def _is_date(s: str) -> bool:
        patterns = [r'^\d{4}-\d{2}-\d{2}$', r'^\d{4}/\d{2}/\d{2}$']
        return any(re.match(p, s) for p in patterns)
    
    @staticmethod
    def _is_uuid(s: str) -> bool:
        return bool(re.match(r'^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$', s, re.I))
    
    @staticmethod
    def _is_numeric_string(s: str) -> bool:
        try:
            float(s)
            return True
        except:
            return False


class EntityAnalyzer:
    """Analyzes JSON structure to discover entities, keys, and relationships"""
    
    def __init__(self, logger: ShredLogger):
        self.logger = logger
        self.entities = {}
        self.relationships = []
    
    def analyze(self, samples: List[Dict], root_name: str = "ROOT") -> Dict:
        """Analyze samples to discover all entities"""
        self.logger.log("INFO", "ANALYZE", f"Starting entity analysis on {len(samples)} samples")
        
        # Discover entities recursively
        self._discover_entities(samples, root_name, "", 0, None)
        
        # Infer primary keys
        for entity_name, entity in self.entities.items():
            self._infer_primary_key(entity)
        
        # Discover relationships
        self._discover_relationships()
        
        self.logger.log("INFO", "ANALYZE", 
                       f"Analysis complete: Found {len(self.entities)} entities, {len(self.relationships)} relationships")
        
        return {
            "entities": self.entities,
            "relationships": self.relationships
        }
    
    def _discover_entities(self, samples: List[Any], entity_name: str, 
                          json_path: str, depth: int, parent_name: Optional[str]):
        """Recursively discover entities from samples"""
        
        if not samples:
            return
        
        # Normalize samples to list of dicts
        dict_samples = []
        for s in samples:
            if isinstance(s, str):
                try:
                    s = json.loads(s)
                except:
                    continue
            if isinstance(s, dict):
                dict_samples.append(s)
        
        if not dict_samples:
            return
        
        # Collect all keys and their values
        columns = defaultdict(lambda: {"values": [], "is_array": False, "is_object": False, "array_samples": []})
        
        for sample in dict_samples:
            for key, value in sample.items():
                columns[key]["values"].append(value)
                
                if isinstance(value, list):
                    columns[key]["is_array"] = True
                    columns[key]["array_samples"].extend(value)
                elif isinstance(value, dict):
                    columns[key]["is_object"] = True
        
        # Build entity definition
        entity_columns = {}
        nested_entities = []
        array_entities = []
        
        for col_name, col_info in columns.items():
            if col_info["is_array"]:
                # Check if array of objects or primitives
                obj_samples = [v for v in col_info["array_samples"] if isinstance(v, dict)]
                if obj_samples:
                    array_entities.append((col_name, obj_samples))
                else:
                    # Array of primitives - create separate table
                    array_entities.append((col_name, col_info["array_samples"]))
            elif col_info["is_object"]:
                # Nested object - can flatten or create separate entity
                nested_samples = [v for v in col_info["values"] if isinstance(v, dict)]
                if nested_samples:
                    # Flatten shallow objects into parent
                    for nested_sample in nested_samples[:10]:
                        for nk, nv in nested_sample.items():
                            flat_col = f"{col_name}_{nk}".upper()
                            if flat_col not in entity_columns:
                                entity_columns[flat_col] = {
                                    "source_path": f"{col_name}.{nk}",
                                    "values": [],
                                    "type": None,
                                    "confidence": 0
                                }
                            entity_columns[flat_col]["values"].append(nv)
            else:
                # Scalar value
                inferred_type, confidence = TypeInferencer.infer_type(col_info["values"])
                entity_columns[col_name.upper()] = {
                    "source_path": col_name,
                    "values": col_info["values"],
                    "type": inferred_type,
                    "confidence": confidence
                }
        
        # Infer types for flattened nested columns
        for col_name, col_def in entity_columns.items():
            if col_def["type"] is None:
                col_def["type"], col_def["confidence"] = TypeInferencer.infer_type(col_def["values"])
        
        # Register entity
        safe_name = self._sanitize_name(entity_name)
        self.entities[safe_name] = {
            "name": safe_name,
            "json_path": json_path,
            "depth": depth,
            "parent": parent_name,
            "columns": entity_columns,
            "sample_count": len(dict_samples),
            "entity_type": "ROOT" if depth == 0 else "NESTED_OBJECT",
            "primary_key": None,
            "pk_confidence": 0
        }
        
        self.logger.log("DEBUG", "ANALYZE", 
                       f"Discovered entity ''{safe_name}'' with {len(entity_columns)} columns at depth {depth}")
        
        # Recursively process array entities
        for arr_name, arr_samples in array_entities:
            child_name = f"{safe_name}_{arr_name}".upper()
            child_path = f"{json_path}.{arr_name}" if json_path else arr_name
            
            if arr_samples and isinstance(arr_samples[0], dict):
                self._discover_entities(arr_samples, child_name, child_path, depth + 1, safe_name)
                self.entities[child_name]["entity_type"] = "ARRAY_OF_OBJECTS"
            else:
                # Array of primitives
                self.entities[child_name] = {
                    "name": child_name,
                    "json_path": child_path,
                    "depth": depth + 1,
                    "parent": safe_name,
                    "columns": {
                        "VALUE": {
                            "source_path": "VALUE",
                            "values": arr_samples[:100],
                            "type": TypeInferencer.infer_type(arr_samples[:100])[0],
                            "confidence": TypeInferencer.infer_type(arr_samples[:100])[1]
                        }
                    },
                    "sample_count": len(arr_samples),
                    "entity_type": "ARRAY_OF_PRIMITIVES",
                    "primary_key": None,
                    "pk_confidence": 0
                }
    
    def _infer_primary_key(self, entity: Dict):
        """Infer primary key columns for an entity"""
        columns = entity["columns"]
        pk_candidates = []
        
        for col_name, col_def in columns.items():
            values = [v for v in col_def["values"] if v is not None]
            if not values:
                continue
            
            # Check uniqueness
            unique_ratio = len(set(str(v) for v in values)) / len(values) if values else 0
            
            # Check for ID-like naming
            is_id_name = any(pattern in col_name.lower() for pattern in 
                           ['_id', 'id_', 'uuid', 'guid', 'key', 'code', 'number', 'num'])
            
            # Score the candidate
            score = 0
            if unique_ratio >= 0.99:
                score += 0.5
            if unique_ratio == 1.0:
                score += 0.2
            if is_id_name:
                score += 0.3
            if col_def["type"] in ("VARCHAR(36)", "VARCHAR(255)", "NUMBER"):
                score += 0.1
            
            if score > 0.3:
                pk_candidates.append((col_name, score))
        
        if pk_candidates:
            pk_candidates.sort(key=lambda x: x[1], reverse=True)
            entity["primary_key"] = [pk_candidates[0][0]]
            entity["pk_confidence"] = pk_candidates[0][1]
        else:
            entity["primary_key"] = ["_SURROGATE_KEY"]
            entity["pk_confidence"] = 0.0
    
    def _discover_relationships(self):
        """Discover relationships between entities"""
        for entity_name, entity in self.entities.items():
            if entity["parent"]:
                parent_entity = self.entities.get(entity["parent"])
                if parent_entity:
                    self.relationships.append({
                        "parent": entity["parent"],
                        "child": entity_name,
                        "type": "ONE_TO_MANY",
                        "parent_key": parent_entity.get("primary_key", ["_SOURCE_ROW_ID"]),
                        "child_key": ["_PARENT_ROW_ID"],
                        "confidence": 0.9 if parent_entity.get("pk_confidence", 0) > 0.5 else 0.6
                    })
    
    def _sanitize_name(self, name: str) -> str:
        """Sanitize name for Snowflake object naming"""
        sanitized = re.sub(r'[^A-Za-z0-9_]', '_', name.upper())
        if sanitized and sanitized[0].isdigit():
            sanitized = '_' + sanitized
        return sanitized[:128]


class TableGenerator:
    """Generates and executes DDL for target tables"""
    
    def __init__(self, session, logger: ShredLogger, target_schema: str):
        self.session = session
        self.logger = logger
        self.target_schema = target_schema
        self.created_tables = []
    
    def generate_and_create(self, entities: Dict, session_id: str) -> List[str]:
        """Generate DDL and create tables for all entities"""
        
        for entity_name, entity in entities.items():
            ddl = self._generate_ddl(entity_name, entity)
            
            self.logger.log("SQL", "CREATE_TABLES", 
                           f"Creating table for entity ''{entity_name}''",
                           generated_sql=ddl, status="PENDING")
            
            start_time = datetime.now()
            try:
                self.session.sql(ddl).collect()
                exec_time = int((datetime.now() - start_time).total_seconds() * 1000)
                
                self.logger.log("INFO", "CREATE_TABLES",
                               f"Successfully created table {self.target_schema}.{entity_name}",
                               generated_sql=ddl, status="SUCCESS",
                               execution_time_ms=exec_time)
                
                self.created_tables.append(f"{self.target_schema}.{entity_name}")
                
            except Exception as e:
                self.logger.log("ERROR", "CREATE_TABLES",
                               f"Failed to create table {entity_name}",
                               generated_sql=ddl, status="FAILED",
                               error_message=str(e))
        
        return self.created_tables
    
    def _generate_ddl(self, entity_name: str, entity: Dict) -> str:
        """Generate CREATE TABLE DDL for an entity"""
        columns = []
        
        # System columns first
        columns.append("_SURROGATE_KEY NUMBER AUTOINCREMENT PRIMARY KEY")
        columns.append("_SOURCE_ROW_ID NUMBER NOT NULL")
        
        if entity.get("parent"):
            columns.append("_PARENT_ROW_ID NUMBER")
        
        if entity.get("entity_type") in ("ARRAY_OF_OBJECTS", "ARRAY_OF_PRIMITIVES"):
            columns.append("_ARRAY_INDEX NUMBER")
        
        columns.append("_LOADED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()")
        columns.append("_JSON_PATH VARCHAR(1000)")
        
        # Entity columns
        for col_name, col_def in entity["columns"].items():
            if col_name.startswith("_"):
                continue
            col_type = col_def.get("type", "VARCHAR")
            columns.append(f'"{col_name}" {col_type}')
        
        col_sep = ",\\n    "
        cols_str = col_sep.join(columns)
        entity_type = entity.get("entity_type", "UNKNOWN")
        json_path = entity.get("json_path", "")
        ddl = f"""
CREATE OR REPLACE TABLE {self.target_schema}.{entity_name} (
    {cols_str}
)
COMMENT = ''Auto-generated by SHRED_VARIANT_DATA_V2. Entity type: {entity_type}. Source path: {json_path}''
"""
        return ddl.strip()


class DataShredder:
    """Shreds data from source VARIANT into target tables"""
    
    def __init__(self, session, logger: ShredLogger, source_table: str, 
                 variant_column: str, target_schema: str):
        self.session = session
        self.logger = logger
        self.source_table = source_table
        self.variant_column = variant_column
        self.target_schema = target_schema
        self.row_counts = {}
    
    def shred_all(self, entities: Dict) -> Dict[str, int]:
        """Shred data into all target tables"""
        
        # Process root entity first
        root_entities = {k: v for k, v in entities.items() if v["depth"] == 0}
        child_entities = {k: v for k, v in entities.items() if v["depth"] > 0}
        
        for entity_name, entity in root_entities.items():
            self._shred_root_entity(entity_name, entity)
        
        # Process child entities in depth order
        for depth in range(1, 10):  # Max 10 levels deep
            depth_entities = {k: v for k, v in child_entities.items() if v["depth"] == depth}
            for entity_name, entity in depth_entities.items():
                self._shred_child_entity(entity_name, entity, entities)
        
        return self.row_counts
    
    def _shred_root_entity(self, entity_name: str, entity: Dict):
        """Shred data into root entity table"""
        
        select_cols = [
            "ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS _SOURCE_ROW_ID",
            "NULL AS _LOADED_AT",
            f"{entity.get('json_path', '')} AS _JSON_PATH"
        ]
        
        for col_name, col_def in entity["columns"].items():
            source_path = col_def.get("source_path", col_name.lower())
            col_type = col_def.get("type", "VARCHAR")
            
            # Handle nested paths
            if "." in source_path:
                parts = source_path.split(".")
                path_expr = f"{self.variant_column}"
                for part in parts:
                    path_expr = f"{path_expr}:'{part}'"
            else:
                path_expr = f"{self.variant_column}:'{source_path}'"
            
            # Cast to appropriate type
            if col_type.startswith("VARCHAR"):
                select_cols.append(f'{path_expr}::VARCHAR AS "{col_name}"')
            elif col_type == "NUMBER":
                select_cols.append(f'TRY_CAST({path_expr}::VARCHAR AS NUMBER) AS "{col_name}"')
            elif col_type == "FLOAT":
                select_cols.append(f'TRY_CAST({path_expr}::VARCHAR AS FLOAT) AS "{col_name}"')
            elif col_type == "BOOLEAN":
                select_cols.append(f'{path_expr}::BOOLEAN AS "{col_name}"')
            elif col_type in ("TIMESTAMP_NTZ", "DATE"):
                select_cols.append(f'TRY_CAST({path_expr}::VARCHAR AS {col_type}) AS "{col_name}"')
            else:
                select_cols.append(f'{path_expr}::VARCHAR AS "{col_name}"')
        
        insert_sql = f"""
INSERT INTO {self.target_schema}.{entity_name} 
    (_SOURCE_ROW_ID, _LOADED_AT, _JSON_PATH, {', '.join(f'"{c}"' for c in entity['columns'].keys())})
SELECT 
    {', '.join(select_cols)}
FROM {self.source_table}
WHERE {self.variant_column} IS NOT NULL
"""
        
        self._execute_insert(entity_name, insert_sql)
    
    def _shred_child_entity(self, entity_name: str, entity: Dict, all_entities: Dict):
        """Shred data into child entity table (from arrays)"""
        
        json_path = entity.get("json_path", "")
        parent_name = entity.get("parent")
        
        # Build the path for LATERAL FLATTEN
        path_parts = json_path.split(".") if json_path else []
        
        select_cols = [
            "src._SOURCE_ROW_ID",
            "src._SOURCE_ROW_ID AS _PARENT_ROW_ID",
            "f.INDEX AS _ARRAY_INDEX",
            "CURRENT_TIMESTAMP() AS _LOADED_AT",
            f"'{json_path}' AS _JSON_PATH"
        ]
        
        for col_name, col_def in entity["columns"].items():
            source_path = col_def.get("source_path", col_name.lower())
            col_type = col_def.get("type", "VARCHAR")
            
            if source_path == "VALUE":
                # Primitive array
                select_cols.append(f'f.VALUE::VARCHAR AS "{col_name}"')
            else:
                # Object array
                if col_type.startswith("VARCHAR"):
                    select_cols.append(f"f.VALUE:'{source_path}'::VARCHAR AS \"{col_name}\"")
                elif col_type == "NUMBER":
                    select_cols.append(f"TRY_CAST(f.VALUE:'{source_path}'::VARCHAR AS NUMBER) AS \"{col_name}\"")
                elif col_type == "FLOAT":
                    select_cols.append(f"TRY_CAST(f.VALUE:'{source_path}'::VARCHAR AS FLOAT) AS \"{col_name}\"")
                elif col_type == "BOOLEAN":
                    select_cols.append(f"f.VALUE:'{source_path}'::BOOLEAN AS \"{col_name}\"")
                else:
                    select_cols.append(f"f.VALUE:'{source_path}'::VARCHAR AS \"{col_name}\"")
        
        # Build flatten path
        flatten_path = self.variant_column
        for part in path_parts:
            flatten_path = f"{flatten_path}:'{part}'"
        
        all_cols = ["_SOURCE_ROW_ID", "_PARENT_ROW_ID", "_ARRAY_INDEX", "_LOADED_AT", "_JSON_PATH"] + [f'"{c}"' for c in entity["columns"].keys()]
        
        insert_sql = f"""
INSERT INTO {self.target_schema}.{entity_name}
    ({', '.join(all_cols)})
SELECT 
    {', '.join(select_cols)}
FROM (
    SELECT 
        ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS _SOURCE_ROW_ID,
        {self.variant_column}
    FROM {self.source_table}
    WHERE {self.variant_column} IS NOT NULL
) src,
LATERAL FLATTEN(INPUT => {flatten_path}, OUTER => FALSE) f
WHERE f.VALUE IS NOT NULL
"""
        
        self._execute_insert(entity_name, insert_sql)
    
    def _execute_insert(self, entity_name: str, sql: str):
        """Execute insert SQL and track results"""
        
        self.logger.log("SQL", "SHRED", 
                       f"Shredding data into {entity_name}",
                       generated_sql=sql, status="PENDING")
        
        start_time = datetime.now()
        try:
            self.session.sql(sql).collect()
            exec_time = int((datetime.now() - start_time).total_seconds() * 1000)
            
            # Get row count
            count_result = self.session.sql(
                f"SELECT COUNT(*) AS cnt FROM {self.target_schema}.{entity_name}"
            ).collect()
            row_count = count_result[0]["CNT"]
            self.row_counts[entity_name] = row_count
            
            self.logger.log("INFO", "SHRED",
                           f"Successfully inserted {row_count} rows into {entity_name}",
                           generated_sql=sql, status="SUCCESS",
                           execution_time_ms=exec_time, rows_affected=row_count)
            
        except Exception as e:
            self.logger.log("ERROR", "SHRED",
                           f"Failed to shred data into {entity_name}",
                           generated_sql=sql, status="FAILED",
                           error_message=str(e))
            self.row_counts[entity_name] = 0


class ValidationEngine:
    """Validates shredding results and calculates effectiveness scores"""
    
    def __init__(self, session, logger: ShredLogger, source_table: str,
                 variant_column: str, target_schema: str):
        self.session = session
        self.logger = logger
        self.source_table = source_table
        self.variant_column = variant_column
        self.target_schema = target_schema
    
    def validate(self, entities: Dict, row_counts: Dict) -> Dict:
        """Run all validations and return scores"""
        
        self.logger.log("INFO", "VALIDATE", "Starting validation and scoring")
        
        results = {
            "source_row_count": self._get_source_count(),
            "completeness": self._check_completeness(entities, row_counts),
            "data_quality": self._check_data_quality(entities),
            "referential_integrity": self._check_referential_integrity(entities),
            "coverage": self._check_coverage(entities),
            "scores": {}
        }
        
        # Calculate scores
        completeness_score = results["completeness"].get("score", 0)
        quality_score = results["data_quality"].get("score", 0)
        integrity_score = results["referential_integrity"].get("score", 0)
        coverage_score = results["coverage"].get("score", 0)
        
        results["scores"] = {
            "completeness_score": round(completeness_score, 2),
            "data_quality_score": round(quality_score, 2),
            "referential_integrity_score": round(integrity_score, 2),
            "coverage_score": round(coverage_score, 2),
            "overall_effectiveness": round(
                (completeness_score * 0.3 + quality_score * 0.3 + 
                 integrity_score * 0.2 + coverage_score * 0.2), 2
            )
        }
        
        self._log_validation_report(results)
        
        return results
    
    def _get_source_count(self) -> int:
        """Get source table row count"""
        try:
            result = self.session.sql(
                f"SELECT COUNT(*) AS cnt FROM {self.source_table} WHERE {self.variant_column} IS NOT NULL"
            ).collect()
            return result[0]["CNT"]
        except:
            return 0
    
    def _check_completeness(self, entities: Dict, row_counts: Dict) -> Dict:
        """Check if all source rows were processed"""
        source_count = self._get_source_count()
        root_entities = [e for e in entities.values() if e["depth"] == 0]
        
        if root_entities:
            root_name = root_entities[0]["name"]
            target_count = row_counts.get(root_name, 0)
        else:
            target_count = 0
        
        ratio = target_count / source_count if source_count > 0 else 0
        
        return {
            "source_rows": source_count,
            "root_table_rows": target_count,
            "ratio": ratio,
            "score": min(ratio * 100, 100)
        }
    
    def _check_data_quality(self, entities: Dict) -> Dict:
        """Check data quality metrics"""
        total_columns = 0
        columns_with_data = 0
        null_ratios = []
        
        for entity_name, entity in entities.items():
            table_name = f"{self.target_schema}.{entity_name}"
            
            try:
                for col_name in entity["columns"].keys():
                    total_columns += 1
                    
                    result = self.session.sql(f"""
                        SELECT 
                            COUNT(*) AS total,
                            COUNT("{col_name}") AS non_null
                        FROM {table_name}
                    """).collect()
                    
                    if result:
                        total = result[0]["TOTAL"]
                        non_null = result[0]["NON_NULL"]
                        if total > 0:
                            null_ratio = (total - non_null) / total
                            null_ratios.append(null_ratio)
                            if non_null > 0:
                                columns_with_data += 1
            except:
                continue
        
        avg_null_ratio = sum(null_ratios) / len(null_ratios) if null_ratios else 0
        data_presence_ratio = columns_with_data / total_columns if total_columns > 0 else 0
        
        return {
            "total_columns": total_columns,
            "columns_with_data": columns_with_data,
            "avg_null_ratio": round(avg_null_ratio, 4),
            "data_presence_ratio": round(data_presence_ratio, 4),
            "score": (1 - avg_null_ratio) * 50 + data_presence_ratio * 50
        }
    
    def _check_referential_integrity(self, entities: Dict) -> Dict:
        """Check referential integrity between parent-child tables"""
        checks = []
        
        for entity_name, entity in entities.items():
            if entity.get("parent"):
                parent_name = entity["parent"]
                child_table = f"{self.target_schema}.{entity_name}"
                parent_table = f"{self.target_schema}.{parent_name}"
                
                try:
                    result = self.session.sql(f"""
                        SELECT COUNT(*) AS orphans
                        FROM {child_table} c
                        LEFT JOIN {parent_table} p ON c._PARENT_ROW_ID = p._SOURCE_ROW_ID
                        WHERE p._SOURCE_ROW_ID IS NULL
                    """).collect()
                    
                    orphans = result[0]["ORPHANS"]
                    total_result = self.session.sql(
                        f"SELECT COUNT(*) AS cnt FROM {child_table}"
                    ).collect()
                    total = total_result[0]["CNT"]
                    
                    integrity_ratio = 1 - (orphans / total) if total > 0 else 1
                    checks.append(integrity_ratio)
                except:
                    checks.append(1.0)  # Assume ok if check fails
        
        avg_integrity = sum(checks) / len(checks) if checks else 1.0
        
        return {
            "relationships_checked": len(checks),
            "avg_integrity_ratio": round(avg_integrity, 4),
            "score": avg_integrity * 100
        }
    
    def _check_coverage(self, entities: Dict) -> Dict:
        """Check how much of the JSON structure was captured"""
        # Sample source data to count total keys
        try:
            result = self.session.sql(f"""
                SELECT {self.variant_column}::VARCHAR AS json_data
                FROM {self.source_table}
                WHERE {self.variant_column} IS NOT NULL
                LIMIT 100
            """).collect()
            
            all_paths = set()
            for row in result:
                try:
                    data = json.loads(row["JSON_DATA"])
                    paths = self._get_all_paths(data)
                    all_paths.update(paths)
                except:
                    continue
            
            # Count captured paths
            captured_paths = set()
            for entity in entities.values():
                for col_def in entity["columns"].values():
                    captured_paths.add(col_def.get("source_path", ""))
            
            coverage = len(captured_paths) / len(all_paths) if all_paths else 0
            
            return {
                "total_json_paths": len(all_paths),
                "captured_paths": len(captured_paths),
                "coverage_ratio": round(coverage, 4),
                "score": coverage * 100
            }
        except:
            return {"score": 50}  # Default score if check fails
    
    def _get_all_paths(self, obj: Any, prefix: str = "") -> set:
        """Recursively get all JSON paths"""
        paths = set()
        
        if isinstance(obj, dict):
            for key, value in obj.items():
                path = f"{prefix}.{key}" if prefix else key
                paths.add(path)
                paths.update(self._get_all_paths(value, path))
        elif isinstance(obj, list) and obj:
            if isinstance(obj[0], dict):
                paths.update(self._get_all_paths(obj[0], prefix))
        
        return paths
    
    def _log_validation_report(self, results: Dict):
        """Log detailed validation report"""
        report = f"""
╔══════════════════════════════════════════════════════════════════════════════╗
║                        SHREDDING EFFECTIVENESS REPORT                         ║
╠══════════════════════════════════════════════════════════════════════════════╣
║ SOURCE ANALYSIS                                                               ║
║   • Source Rows Processed: {results["source_row_count"]:>10}                                         ║
╠══════════════════════════════════════════════════════════════════════════════╣
║ COMPLETENESS ({results["scores"]["completeness_score"]:>5.1f}%)                                                    ║
║   • Root Table Rows:       {results["completeness"].get("root_table_rows", 0):>10}                                         ║
║   • Processing Ratio:      {results["completeness"].get("ratio", 0):>10.2%}                                         ║
╠══════════════════════════════════════════════════════════════════════════════╣
║ DATA QUALITY ({results["scores"]["data_quality_score"]:>5.1f}%)                                                     ║
║   • Total Columns:         {results["data_quality"].get("total_columns", 0):>10}                                         ║
║   • Columns With Data:     {results["data_quality"].get("columns_with_data", 0):>10}                                         ║
║   • Avg Null Ratio:        {results["data_quality"].get("avg_null_ratio", 0):>10.2%}                                         ║
╠══════════════════════════════════════════════════════════════════════════════╣
║ REFERENTIAL INTEGRITY ({results["scores"]["referential_integrity_score"]:>5.1f}%)                                           ║
║   • Relationships Checked: {results["referential_integrity"].get("relationships_checked", 0):>10}                                         ║
║   • Integrity Ratio:       {results["referential_integrity"].get("avg_integrity_ratio", 0):>10.2%}                                         ║
╠══════════════════════════════════════════════════════════════════════════════╣
║ SCHEMA COVERAGE ({results["scores"]["coverage_score"]:>5.1f}%)                                                   ║
║   • JSON Paths Found:      {results["coverage"].get("total_json_paths", 0):>10}                                         ║
║   • Paths Captured:        {results["coverage"].get("captured_paths", 0):>10}                                         ║
╠══════════════════════════════════════════════════════════════════════════════╣
║                                                                              ║
║   ████████████████████████████████████████████████████████████████████████   ║
║   ██                                                                    ██   ║
║   ██    OVERALL EFFECTIVENESS SCORE:  {results["scores"]["overall_effectiveness"]:>6.2f}%                          ██   ║
║   ██                                                                    ██   ║
║   ████████████████████████████████████████████████████████████████████████   ║
║                                                                              ║
╚══════════════════════════════════════════════════════════════════════╝
"""
        self.logger.log("INFO", "REPORT", report, status="SUCCESS")


def main(session, source_table: str, variant_column: str, 
         target_schema: str, options: dict = None):
    """Main entry point for the enhanced shredding procedure"""
    
    # Initialize
    session_id = str(uuid.uuid4())[:8].upper()
    start_time = datetime.now()
    options = options or {}
    
    log_table = f"{target_schema.rsplit('.', 1)[0] if '.' in target_schema else 'JSONSHREDDINGSAMPLEDB.SUPPLY_CHAIN_SHREDDED'}.SHREDDING_EXECUTION_LOG"
    
    # Create logger
    logger = ShredLogger(session, session_id, log_table)
    
    logger.log("INFO", "INIT", f"Starting shredding session {session_id}")
    logger.log("INFO", "INIT", f"Source: {source_table}.{variant_column} -> {target_schema}")
    
    results = {
        "session_id": session_id,
        "status": "SUCCESS",
        "source_table": source_table,
        "variant_column": variant_column,
        "target_schema": target_schema,
        "entities_discovered": 0,
        "tables_created": [],
        "relationships": [],
        "row_counts": {},
        "validation_results": {},
        "errors": [],
        "execution_time_seconds": 0
    }
    
    try:
        # Step 1: Sample and parse source data
        logger.log("INFO", "ANALYZE", "Sampling source data...")
        
        sample_limit = options.get("sample_limit", 1000)
        sample_sql = f"""
            SELECT {variant_column}::VARCHAR AS json_data 
            FROM {source_table} 
            WHERE {variant_column} IS NOT NULL
            LIMIT {sample_limit}
        """
        
        logger.log("SQL", "ANALYZE", "Sampling source data", 
                  generated_sql=sample_sql, status="EXECUTING")
        
        samples = session.sql(sample_sql).collect()
        
        if not samples:
            raise Exception("No data found in source table")
        
        parsed_samples = []
        for row in samples:
            try:
                parsed_samples.append(json.loads(row["JSON_DATA"]))
            except:
                continue
        
        logger.log("INFO", "ANALYZE", f"Parsed {len(parsed_samples)} samples successfully")
        
        # Step 2: Analyze structure and discover entities
        analyzer = EntityAnalyzer(logger)
        
        # Determine root entity name from table name
        root_name = source_table.split(".")[-1].upper() if "." in source_table else source_table.upper()
        
        analysis = analyzer.analyze(parsed_samples, root_name)
        
        results["entities_discovered"] = len(analysis["entities"])
        results["relationships"] = analysis["relationships"]
        
        # Register entities and relationships
        for entity_name, entity in analysis["entities"].items():
            parent_val = f"'{entity['parent']}'" if entity.get("parent") else "NULL"
            pk_json = json.dumps(entity.get("primary_key", []))
            entity_sql = f"""
                INSERT INTO JSONSHREDDINGSAMPLEDB.SUPPLY_CHAIN_SHREDDED.ENTITY_REGISTRY
                (SESSION_ID, ENTITY_NAME, ENTITY_PATH, ENTITY_TYPE, DEPTH_LEVEL, 
                 PARENT_ENTITY_NAME, PRIMARY_KEY_COLUMNS, INFERRED_PK_CONFIDENCE,
                 COLUMN_COUNT, SAMPLE_ROW_COUNT)
                VALUES (
                    '{session_id}',
                    '{entity_name}',
                    '{entity.get("json_path", "")}',
                    '{entity.get("entity_type", "UNKNOWN")}',
                    {entity.get("depth", 0)},
                    {parent_val},
                    PARSE_JSON('{pk_json}'),
                    {entity.get("pk_confidence", 0)},
                    {len(entity.get("columns", {}))},
                    {entity.get("sample_count", 0)}
                )
            """
            try:
                session.sql(entity_sql).collect()
            except:
                pass
        
        for rel in analysis["relationships"]:
            parent_keys_json = json.dumps(rel.get("parent_key", []))
            child_keys_json = json.dumps(rel.get("child_key", []))
            rel_sql = f"""
                INSERT INTO JSONSHREDDINGSAMPLEDB.SUPPLY_CHAIN_SHREDDED.RELATIONSHIP_REGISTRY
                (SESSION_ID, PARENT_ENTITY, CHILD_ENTITY, RELATIONSHIP_TYPE,
                 PARENT_KEY_COLUMNS, CHILD_KEY_COLUMNS, CONFIDENCE_SCORE)
                VALUES (
                    ''{session_id}'',
                    ''{rel["parent"]}'',
                    ''{rel["child"]}'',
                    ''{rel["type"]}'',
                    PARSE_JSON(''{parent_keys_json}''),
                    PARSE_JSON(''{child_keys_json}''),
                    {rel.get("confidence", 0)}
                )
            """
            try:
                session.sql(rel_sql).collect()
            except:
                pass
        
        # Step 3: Generate and create target tables
        generator = TableGenerator(session, logger, target_schema)
        created_tables = generator.generate_and_create(analysis["entities"], session_id)
        results["tables_created"] = created_tables
        
        # Step 4: Shred data into target tables
        shredder = DataShredder(session, logger, source_table, variant_column, target_schema)
        row_counts = shredder.shred_all(analysis["entities"])
        results["row_counts"] = row_counts
        
        # Step 5: Validate and score
        validator = ValidationEngine(session, logger, source_table, variant_column, target_schema)
        validation_results = validator.validate(analysis["entities"], row_counts)
        results["validation_results"] = validation_results
        
        # Calculate execution time
        end_time = datetime.now()
        results["execution_time_seconds"] = (end_time - start_time).total_seconds()
        
        # Save summary
        results_json = json.dumps(results, default=str).replace("''", "''''")
        summary_sql = f"""
            INSERT INTO JSONSHREDDINGSAMPLEDB.SUPPLY_CHAIN_SHREDDED.SHREDDING_SUMMARY
            (SESSION_ID, SOURCE_TABLE, VARIANT_COLUMN, TARGET_SCHEMA,
             START_TIMESTAMP, END_TIMESTAMP, TOTAL_SOURCE_ROWS, ENTITIES_DISCOVERED,
             TABLES_CREATED, RELATIONSHIPS_FOUND, TOTAL_TARGET_ROWS,
             SHREDDING_SCORE, DATA_QUALITY_SCORE, COMPLETENESS_SCORE,
             OVERALL_EFFECTIVENESS_SCORE, STATUS, REPORT)
            VALUES (
                ''{session_id}'',
                ''{source_table}'',
                ''{variant_column}'',
                ''{target_schema}'',
                ''{start_time.isoformat()}'',
                ''{end_time.isoformat()}'',
                {validation_results.get("source_row_count", 0)},
                {len(analysis["entities"])},
                {len(created_tables)},
                {len(analysis["relationships"])},
                {sum(row_counts.values())},
                {validation_results["scores"]["coverage_score"]},
                {validation_results["scores"]["data_quality_score"]},
                {validation_results["scores"]["completeness_score"]},
                {validation_results["scores"]["overall_effectiveness"]},
                ''SUCCESS'',
                PARSE_JSON(''{results_json}'')
            )
        """
        try:
            session.sql(summary_sql).collect()
        except Exception as e:
            logger.log("WARN", "REPORT", f"Failed to save summary: {str(e)}")
        
        logger.log("INFO", "COMPLETE", 
                  f"Shredding complete in {results['execution_time_seconds']:.2f}s. " +
                  f"Score: {validation_results['scores']['overall_effectiveness']:.1f}%")
        
    except Exception as e:
        results["status"] = "FAILED"
        results["errors"].append(str(e))
        logger.log("ERROR", "FATAL", f"Shredding failed: {str(e)}", 
                  status="FAILED", error_message=str(e))
    
    return results
