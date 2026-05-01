#!/usr/bin/env python3
"""
Maestro Dispatch List Worker
Fetches dispatch list for a single tool and saves it to the database.

This worker is spawned by the Maestro orchestration service to handle
individual tool dispatch list generation and database caching operations.

Calls status_tool.exe to generate dispatch lists and saves them to que_displist table.
Logs performance metrics to que_stats_usage table.
"""

import sys
import os
import argparse
import subprocess
import time
import traceback
from pathlib import Path
from datetime import datetime

# Import custom utilities
import python_utility
from db_obj import DBObj


# Configuration
logfile = None #will be set based on tool name
logPrefix = '[WORKER] '

Config = None
Current_Env = None
DB = None

def log(message):
    """Log message with worker prefix"""
    python_utility.log_message(logPrefix + message, logfile)

def get_log_filename(tool_name):
    """
    Generate unique log filename for this worker based on tool name.
    Sanitizes tool name to be filesystem-safe.
    
    Args:
        tool_name: The tool name
        
    Returns:
        str: Log filename in format 'logs/maestro_worker_{safe_tool_name}.log'
    """
    # Sanitize tool name for filesystem
    # Replace characters that might cause issues in filenames
    safe_name = tool_name.replace('\\', '_').replace('/', '_').replace(':', '_').replace('*', '_')
    safe_name = safe_name.replace('?', '_').replace('"', '_').replace('<', '_').replace('>', '_')
    safe_name = safe_name.replace('|', '_')
    
    # Create logs directory if it doesn't exist
    log_dir = Path('logs')
    log_dir.mkdir(exist_ok=True)
    
    return f'logs/maestro_worker_{safe_name}.log'

class DispatchFetchError(Exception):
    """Custom exception for dispatch fetch failures"""
    pass


def generate_dispatch_list(tool_name, status_tool_exe, dispatch_server, dispatch_port):
    """
    Calls status_tool.exe to generate dispatch list for the specified tool.
    
    Command format:
    status_tool.exe <server> <port> dlis Station <tool_name>
    
    Output is captured from stdout instead of being written to a file.
    
    Args:
        tool_name: The tool name (e.g., WM_X2_GenerateRoutesFromLotCallStack_DISP)
        status_tool_exe: Path to status_tool.exe
        dispatch_server: Dispatch server hostname (from load balancer)
        dispatch_port: Dispatch server port (from load balancer)
        
    Returns:
        tuple: (dispatch_list_data, file_size, elapsed_time, retry_count)
            - dispatch_list_data: The actual dispatch list output (string)
            - file_size: Size of output in bytes
            - elapsed_time: Command execution time in seconds
            - retry_count: Number of retries performed
        
    Raises:
        DispatchFetchError: If generation fails after retries
    """
    log(f"start of generate_dispatch_list def for tool {tool_name}")
    
    max_retries = Config['maestro']['max_retries']
    command_timeout = Config['maestro']['command_timeout']
    
    for attempt in range(1, max_retries + 1):
        try:
            log(f"generating dispatch list for tool {tool_name} (attempt {attempt}/{max_retries})")
            log(f"using dispatcher: {dispatch_server}:{dispatch_port}")
            
            # Build command arguments - using 'dlis' instead of 'dlisfilelocal'
            cmd = [
                status_tool_exe,
                dispatch_server,
                dispatch_port,
                "dlis",
                "Station",
                tool_name
            ]
            
            log(f"executing command: {' '.join(cmd)}")
            
            # Execute status_tool.exe and capture stdout
            start_time = time.time()
            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=command_timeout
            )
            elapsed_time = time.time() - start_time
            
            # Log stderr for debugging (stdout contains the dispatch list)
            if result.stderr:
                log(f"status_tool.exe stderr: {result.stderr}")
            
            # Check return code
            if result.returncode != 0:
                error_msg = f"status_tool.exe returned error code {result.returncode}: {result.stderr}"
                log(f"ERROR: {error_msg}")
                raise DispatchFetchError(error_msg)
            
            # Verify stdout has content
            dispatch_list_data = result.stdout
            if not dispatch_list_data or len(dispatch_list_data.strip()) == 0:
                error_msg = f"status_tool.exe generated empty output for tool {tool_name}"
                log(f"ERROR: {error_msg}")
                raise DispatchFetchError(error_msg)
            
            # Calculate size in bytes
            file_size = len(dispatch_list_data.encode('utf-8'))
            retry_count = attempt - 1  # Number of retries (not including successful attempt)
            
            log(f"successfully generated dispatch list for tool {tool_name}")
            log(f"dispatcher: {dispatch_server}:{dispatch_port}, size: {file_size} bytes, time: {elapsed_time:.2f}s")
            log(f"end of generate_dispatch_list def for tool {tool_name}")
            
            return dispatch_list_data, file_size, elapsed_time, retry_count
            
        except subprocess.TimeoutExpired:
            log(f"WARNING: timeout waiting for status_tool.exe for tool {tool_name} (attempt {attempt}/{max_retries})")
            if attempt == max_retries:
                error_msg = f"timeout after {max_retries} attempts for tool {tool_name}"
                log(f"ERROR: {error_msg}")
                raise DispatchFetchError(error_msg)
                
        except subprocess.SubprocessError as e:
            log(f"WARNING: subprocess error for tool {tool_name}: {e} (attempt {attempt}/{max_retries})")
            if attempt == max_retries:
                error_msg = f"subprocess error after {max_retries} attempts: {e}"
                log(f"ERROR: {error_msg}")
                raise DispatchFetchError(error_msg)
                
        except DispatchFetchError:
            # Re-raise our custom errors
            if attempt == max_retries:
                raise
            log(f"retrying after error (attempt {attempt}/{max_retries})")
            
        except Exception as e:
            log(f"ERROR: unexpected error generating dispatch for tool {tool_name}: {e}")
            log(f"Traceback:\n{traceback.format_exc()}")
            raise DispatchFetchError(f"unexpected error: {e}")
    
    # Should never reach here
    error_msg = "generation failed for unknown reason"
    log(f"ERROR: {error_msg}")
    raise DispatchFetchError(error_msg)


def save_to_database(tool_name, dispatch_list_data, auto_commit=True):
    """
    Saves dispatch list to que_displist table using stored procedure.
    
    Uses MERGE logic via sp_upsert_dispatch_list to handle both INSERT and UPDATE.
    
    Args:
        tool_name: The tool/station identifier
        dispatch_list_data: The dispatch list data (string/CLOB)
        auto_commit: If True, commit immediately; if False, defer commit to caller
        
    Returns:
        float: Time taken for database operation in seconds
        
    Raises:
        Exception: If database operation fails
    """
    log(f"start of save_to_database def for tool {tool_name}")
    
    try:
        start_db_time = time.time()
        
        # Call stored procedure via SQL file
        DB.execute_sql_file(
            'upsert_dispatch_list',
            return_results=False,
            params={
                'equip_id': tool_name,
                'dispatch_list': dispatch_list_data
            },
            sql_directory='sql/dm'
        )
        
        # Only commit if auto_commit is True
        if auto_commit:
            DB.commit()
        
        db_write_duration = time.time() - start_db_time
        
        log(f"successfully saved dispatch list to database for tool {tool_name} ({db_write_duration:.3f} seconds)")
        log(f"end of save_to_database def for tool {tool_name}")
        
        return db_write_duration
        
    except Exception as e:
        log(f"ERROR: failed to save to database for tool {tool_name}: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
        raise


def log_stats(tool_name, call_timestamp, duration_seconds, command_duration_seconds, 
              db_write_duration_seconds, status, dispatch_server, dispatch_port,
              dispatch_list_size=None, error_message=None, retry_count=0, 
              priority_tier=None, queue_time_seconds=None, batch_id=None, auto_commit=True):
    """
    Logs performance statistics to que_stats_usage table.
    
    Args:
        tool_name: Tool/station identifier
        call_timestamp: When the worker started processing
        duration_seconds: Total worker execution time
        command_duration_seconds: status_tool.exe execution time
        db_write_duration_seconds: Database write time
        status: SUCCESS, FAILED, or TIMEOUT
        dispatch_server: Which dispatch server was used
        dispatch_port: Which port was used
        dispatch_list_size: Size in bytes (optional)
        error_message: Error details if failed (optional)
        retry_count: Number of retries (default 0)
        priority_tier: 1, 2, or 3 (optional)
        queue_time_seconds: Time waiting for worker (optional)
        batch_id: Batch identifier for this cycle (optional)
        auto_commit: If True, commit immediately; if False, defer commit to caller
    """
    log(f"start of log_stats def for tool {tool_name}")
    
    try:
        # Get worker ID (process ID)
        worker_id = f"worker_{os.getpid()}"
        
        # Format dispatch server with port for logging
        dispatch_server_full = f"{dispatch_server}:{dispatch_port}"
        
        # Call source is always MAESTRO for this worker
        # (FORCE_FRESH requests go directly to server, not through workers)
        called_by = 'MAESTRO'
        
        # Insert stats record
        DB.execute_sql_file(
            'insert_stats_usage',
            return_results=False,
            params={
                'equip_id': tool_name,
                'call_timestamp': call_timestamp,
                'duration_seconds': duration_seconds,
                'command_duration_seconds': command_duration_seconds,
                'db_write_duration_seconds': db_write_duration_seconds,
                'queue_time_seconds': queue_time_seconds,
                'status': status,
                'dispatch_list_size': dispatch_list_size,
                'error_message': error_message,
                'retry_count': retry_count,
                'priority_tier': priority_tier,
                'called_by': called_by,
                'worker_id': worker_id,
                'dispatch_server': dispatch_server_full,
                'batch_id': batch_id
            },
            sql_directory='sql/dm'
        )
        
        # Only commit if auto_commit is True
        if auto_commit:
            DB.commit()
        
        log(f"successfully logged stats for tool {tool_name} (batch_id: {batch_id}, dispatcher: {dispatch_server_full})")
        log(f"end of log_stats def for tool {tool_name}")
        
    except Exception as e:
        log(f"ERROR: failed to log stats for tool {tool_name}: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
        # Don't raise - stats logging failure shouldn't fail the worker

def save_dispatch_and_log_stats(tool_name, dispatch_list_data, 
                                 call_timestamp, command_duration, 
                                 file_size, retry_count, priority_tier,
                                 queue_time_seconds, batch_id,
                                 dispatch_server, dispatch_port):
    """
    Convenience function: saves dispatch list and logs stats in single transaction.
    
    This combines both database operations (UPSERT dispatch list + INSERT stats)
    into a single transaction with one commit, reducing database round-trips
    and ensuring atomicity.
    
    Args:
        tool_name: Tool/station identifier
        dispatch_list_data: The dispatch list data (CLOB)
        call_timestamp: When worker started processing
        command_duration: Time for status_tool.exe execution
        file_size: Size of dispatch list in bytes
        retry_count: Number of retries performed
        priority_tier: 1, 2, or 3
        queue_time_seconds: Time spent waiting in queue
        batch_id: Batch identifier for this cycle
        dispatch_server: Dispatch server hostname
        dispatch_port: Dispatch server port
        
    Returns:
        float: Total database write duration (both operations + commit)
        
    Raises:
        Exception: If either operation fails (entire transaction is rolled back)
    """
    log(f"start of save_dispatch_and_log_stats for {tool_name} (single transaction)")
    
    try:
        start_db_time = time.time()
        
        # Operation 1: Save dispatch list (no commit yet)
        save_to_database(tool_name, dispatch_list_data, auto_commit=False)
        
        # Operation 2: Log stats (no commit yet)
        # Note: We pass the total_duration as None initially since we're still calculating it
        log_stats(
            tool_name=tool_name,
            call_timestamp=call_timestamp,
            duration_seconds=None,  # Will be calculated in main() after this returns
            command_duration_seconds=command_duration,
            db_write_duration_seconds=None,  # Will be set after we know total time
            status='SUCCESS',
            dispatch_server=dispatch_server,
            dispatch_port=dispatch_port,
            dispatch_list_size=file_size,
            retry_count=retry_count,
            priority_tier=priority_tier,
            queue_time_seconds=queue_time_seconds,
            batch_id=batch_id,
            auto_commit=False  # Don't commit yet!
        )
        
        # Single commit for both operations
        DB.commit()
        
        db_write_duration = time.time() - start_db_time
        
        log(f"transaction complete: {tool_name} in {db_write_duration:.3f}s (UPSERT + INSERT + COMMIT)")
        log(f"end of save_dispatch_and_log_stats for {tool_name}")
        
        return db_write_duration
        
    except Exception as e:
        log(f"ERROR: transaction failed for {tool_name}: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
        
        # Rollback the entire transaction
        try:
            log(f"rolling back transaction for {tool_name}")
            DB.rollback()
        except Exception as rollback_error:
            log(f"ERROR: rollback failed: {rollback_error}")
        
        raise

def send_error_email(tool_name, error_message):
    """
    Send error notification email using email_alert.py
    
    Args:
        tool_name: The tool that failed
        error_message: The error message to send
    """
    log("start of send_error_email def")
    
    try:
        if Config['environment']['broadcast']:
            python_call = Config['environment'][f"{Current_Env}_python_call"]
            recipient = Config[f'{Current_Env}_email']['receiver']
            
            subject_line = f"Maestro Worker Error - Tool: {tool_name}"
            timestamp = datetime.now().strftime('%d-%b-%Y %H:%M:%S')
            
            email_body = f"""
            <html>
            <body>
            <h2>Maestro Worker Error Alert</h2>
            <p><strong>Tool Name:</strong> {tool_name}</p>
            <p><strong>Timestamp:</strong> {timestamp}</p>
            <p><strong>Error Details:</strong></p>
            <pre>{error_message}</pre>
            </body>
            </html>
            """
            
            email_body = python_utility.remove_non_breaking_space(email_body)
            
            log(f"sending error email to {recipient}")
            subprocess.run(
                [python_call, 'email_alert.py', '-email_to', recipient, '-message', email_body, '-subject', subject_line],
                check=True
            )
            log("error email sent successfully")
        else:
            log("broadcast disabled in config, skipping error email")
            
    except Exception as e:
        log(f"ERROR: failed to send error email: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
    
    log("end of send_error_email def")


def main():
    """
    Main entry point for the worker process.
    
    Exit codes:
        0: Success
        1: Invalid arguments or configuration
        2: Generation failed
        3: Database write failed
        4: Other error
    """
    global Config, Current_Env, DB, logfile
    
    parser = argparse.ArgumentParser(
        description='Generate and cache dispatch list for a single tool'
    )
    parser.add_argument(
        'tool_name',
        type=str,
        help='Tool name to generate dispatch list for (e.g., WM_X2_GenerateRoutesFromLotCallStack_DISP)'
    )
    parser.add_argument(
        '--config',
        type=str,
        default='maestro_config',
        help='Configuration file name (default: maestro_config)'
    )
    parser.add_argument(
        '--dispatch-server',
        type=str,
        required=True,
        help='Dispatch server hostname (assigned by load balancer)'
    )
    parser.add_argument(
        '--dispatch-port',
        type=str,
        required=True,
        help='Dispatch server port (assigned by load balancer)'
    )
    parser.add_argument(
        '--priority-tier',
        type=int,
        choices=[1, 2, 3],
        help='Priority tier: 1 (High), 2 (Medium), 3 (Low)'
    )
    parser.add_argument(
        '--queue-time',
        type=float,
        help='Time spent waiting in queue (seconds)'
    )
    parser.add_argument(
        '--batch-id',
        type=str,
        help='Batch identifier for this cycle (format: YYMMDD-HHMMSS)'
    )
    parser.add_argument(
        '--verbose',
        action='store_true',
        help='Enable verbose logging'
    )
    
    args = parser.parse_args()
    
    tool_name = args.tool_name
    dispatch_server = args.dispatch_server
    dispatch_port = args.dispatch_port
    priority_tier = args.priority_tier
    queue_time_seconds = args.queue_time
    batch_id = args.batch_id
    
    # Validate tool name
    if not tool_name:
        print("ERROR: tool name cannot be empty")
        return 1
        
    # Set log file for this specific tool
    logfile = get_log_filename(tool_name)
    
    # Record when worker actually started processing
    call_timestamp = datetime.now()
    start_total_time = time.time()
    
    log("=" * 100)
    log("START OF fetch_tool_dispatch WORKER")
    
    log(f"processing tool: {tool_name}")
    log(f"log file: {logfile}")
    log(f"assigned dispatcher: {dispatch_server}:{dispatch_port}")
    if priority_tier:
        log(f"priority tier: {priority_tier}")
    if queue_time_seconds:
        log(f"queue time: {queue_time_seconds:.3f} seconds")
    if batch_id:
        log(f"batch_id: {batch_id}")
    
    try:
        # Load configuration
        log(f"read config from {args.config}.json")
        Config = python_utility.load_config(args.config)
        
        # Get the current environment from the configuration
        log("get the current env from config file")
        Current_Env = Config['environment']['current']
        log(f"current environment: {Current_Env}")
        
        # Get configuration values
        status_tool_exe = Config['maestro']['status_tool_exe']
        
        # Database connection details
        db_username = Config[f'{Current_Env}_worker_db']['username']
        db_password = Config[f'{Current_Env}_worker_db']['password']
        db_dsn = Config[f'{Current_Env}_worker_db']['dsn']
        
        log(f"status_tool_exe: {status_tool_exe}")
        log(f"database DSN: {db_dsn}")
        
        # Validate paths
        if not Path(status_tool_exe).exists():
            error_msg = f"status_tool.exe not found: {status_tool_exe}"
            log(f"ERROR: {error_msg}")
            return 1
        
        # Connect to database
        log("connecting to database")
        DB = DBObj(db_username, db_password, db_dsn)
        DB.connect()
        log("database connection established")
        
        log(f"starting dispatch list generation for tool: {tool_name}")
        
        # Timer 2: Generate dispatch list using status_tool.exe (captures command duration internally)
        dispatch_list_data, file_size, command_duration, retry_count = generate_dispatch_list(
            tool_name,
            status_tool_exe,
            dispatch_server,
            dispatch_port
        )
        
        # Timer 3: Save to database AND log stats in single transaction
        log(f"saving dispatch list and logging stats in single transaction for {tool_name}")
        db_write_duration = save_dispatch_and_log_stats(
            tool_name=tool_name,
            dispatch_list_data=dispatch_list_data,
            call_timestamp=call_timestamp,
            command_duration=command_duration,
            file_size=file_size,
            retry_count=retry_count,
            priority_tier=priority_tier,
            queue_time_seconds=queue_time_seconds,
            batch_id=batch_id,
            dispatch_server=dispatch_server,
            dispatch_port=dispatch_port
        )
        
        # Timer 1: Calculate total duration
        total_duration = time.time() - start_total_time
        
        log(f"performance summary for {tool_name}:")
        log(f"  - dispatcher used: {dispatch_server}:{dispatch_port}")
        log(f"  - total duration: {total_duration:.3f}s")
        log(f"  - command duration: {command_duration:.3f}s")
        log(f"  - db write duration: {db_write_duration:.3f}s")
        log(f"  - dispatch list size: {file_size} bytes")
        log(f"  - retry count: {retry_count}")
        
        log(f"worker completed successfully for tool {tool_name}")
        log("=" * 100)
        log("END OF fetch_tool_dispatch WORKER")
        
        # Flush all log buffers before exit
        python_utility.flush_all_log_buffers()
        
        # Disconnect from database
        DB.disconnect()
        
        return 0
        
    except DispatchFetchError as e:
        error_msg = f"Failed to generate dispatch list: {e}"
        log(f"ERROR: {error_msg}")
        log(f"Traceback:\n{traceback.format_exc()}")
        
        # Calculate duration up to failure point
        total_duration = time.time() - start_total_time
        
        # Log failure stats
        if DB:
            try:
                log_stats(
                    tool_name=tool_name,
                    call_timestamp=call_timestamp,
                    duration_seconds=total_duration,
                    command_duration_seconds=None,
                    db_write_duration_seconds=None,
                    status='FAILED',
                    dispatch_server=dispatch_server,
                    dispatch_port=dispatch_port,
                    error_message=str(e),
                    retry_count=Config['maestro']['max_retries'] if Config else 0,
                    priority_tier=priority_tier,
                    queue_time_seconds=queue_time_seconds,
                    batch_id=batch_id
                )
            except Exception as stats_error:
                log(f"WARNING: could not log failure stats: {stats_error}")
        
        # Send error email if config is loaded
        if Config:
            send_error_email(tool_name, f"{error_msg}\n\nTraceback:\n{traceback.format_exc()}")
        
        # Flush all log buffers before exit
        python_utility.flush_all_log_buffers()
        
        # Disconnect from database if connected
        if DB:
            try:
                DB.disconnect()
            except:
                pass
        
        log("=" * 100)
        log("END OF fetch_tool_dispatch WORKER (FAILED)")
        return 2
        
    except Exception as e:
        error_msg = f"Database operation failed: {e}"
        log(f"ERROR: {error_msg}")
        log(f"Type: {type(e)}")
        log(f"Message: {e}")
        log(f"Arguments: {e.args}")
        log(f"Traceback:\n{traceback.format_exc()}")
        
        # Calculate duration up to failure point
        total_duration = time.time() - start_total_time
        
        # Log failure stats
        if DB:
            try:
                log_stats(
                    tool_name=tool_name,
                    call_timestamp=call_timestamp,
                    duration_seconds=total_duration,
                    command_duration_seconds=None,
                    db_write_duration_seconds=None,
                    status='FAILED',
                    dispatch_server=dispatch_server if dispatch_server else 'UNKNOWN',
                    dispatch_port=dispatch_port if dispatch_port else 'UNKNOWN',
                    error_message=str(e),
                    priority_tier=priority_tier,
                    queue_time_seconds=queue_time_seconds,
                    batch_id=batch_id
                )
            except Exception as stats_error:
                log(f"WARNING: could not log failure stats: {stats_error}")
        
        # Send error email if config is loaded
        if Config:
            send_error_email(tool_name, f"{error_msg}\n\nTraceback:\n{traceback.format_exc()}")
        
        # Flush all log buffers before exit
        python_utility.flush_all_log_buffers()
        
        # Disconnect from database if connected
        if DB:
            try:
                DB.disconnect()
            except:
                pass
        
        log("=" * 100)
        log("END OF fetch_tool_dispatch WORKER (FAILED)")
        return 3


if __name__ == '__main__':
    sys.exit(main())
