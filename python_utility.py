import configparser
import datetime
import json
from pathlib import Path
import threading

class LogBuffer:
    """
    Thread-safe log buffer that accumulates messages and writes them in batches.
    Reduces file I/O overhead significantly for high-frequency logging.
    
    Balanced buffering strategy:
    - Auto-flush after 100 messages (~11 KB buffer)
    - Auto-flush after 60 seconds
    - Manual flush on demand
    - Auto-flush on destruction
    """
    
    def __init__(self, log_file='last_rev_certs.log', auto_flush_size=100, auto_flush_seconds=60):
        """
        Initialize log buffer.
        
        Args:
            log_file: Path to log file
            auto_flush_size: Flush buffer after this many messages (default: 100)
            auto_flush_seconds: Flush buffer after this many seconds (default: 60)
        """
        self.log_file = log_file
        self.buffer = []
        self.lock = threading.Lock()
        self.auto_flush_size = auto_flush_size
        self.auto_flush_seconds = auto_flush_seconds
        self.last_flush_time = datetime.datetime.now()
    
    def add(self, message):
        """
        Add a message to the buffer with timestamp.
        Auto-flushes if buffer size or time threshold is reached.
        
        Args:
            message: Message to log (string or bytes)
        """
        # Handle both string and bytes
        if isinstance(message, bytes):
            message = message.decode('utf-8', errors='replace')
        
        # Get timestamp
        timestamp = datetime.datetime.now().strftime('%d-%b-%Y %H:%M:%S')
        log_line = "[{}] {}\n".format(timestamp, message)
        
        with self.lock:
            self.buffer.append(log_line)
            
            # Check if we need to auto-flush
            should_flush = False
            
            # Check size threshold
            if self.auto_flush_size > 0 and len(self.buffer) >= self.auto_flush_size:
                should_flush = True
            
            # Check time threshold
            if self.auto_flush_seconds > 0:
                elapsed = (datetime.datetime.now() - self.last_flush_time).total_seconds()
                if elapsed >= self.auto_flush_seconds:
                    should_flush = True
            
            if should_flush:
                self._flush_internal()
    
    def _flush_internal(self):
        """Internal flush method (must be called with lock held)"""
        if self.buffer:
            try:
                with open(self.log_file, 'a') as f:
                    f.writelines(self.buffer)
                self.buffer.clear()
                self.last_flush_time = datetime.datetime.now()
            except Exception as e:
                # If flush fails, print to stderr but don't crash
                import sys
                print(f"ERROR: Failed to flush log buffer to {self.log_file}: {e}", file=sys.stderr)
    
    def flush(self):
        """
        Manually flush buffer to file.
        Thread-safe.
        """
        with self.lock:
            self._flush_internal()
    
    def __del__(self):
        """Auto-flush on destruction to prevent log loss"""
        try:
            self.flush()
        except:
            pass

# Global log buffer registry (one buffer per log file)
_log_buffers = {}
_log_buffers_lock = threading.Lock()


def get_log_buffer(log_file='last_rev_certs.log', buffered=True, auto_flush_size=100, auto_flush_seconds=60):
    """
    Get or create a log buffer for the specified log file.
    
    Args:
        log_file: Path to log file
        buffered: If True, use buffering; if False, write immediately
        auto_flush_size: Flush after this many messages (default: 100)
        auto_flush_seconds: Flush after this many seconds (default: 60)
    
    Returns:
        LogBuffer instance or None (if buffered=False)
    """
    if not buffered:
        return None
    
    with _log_buffers_lock:
        if log_file not in _log_buffers:
            _log_buffers[log_file] = LogBuffer(log_file, auto_flush_size, auto_flush_seconds)
        return _log_buffers[log_file]


def flush_all_log_buffers():
    """Flush all active log buffers. Call this before program exit."""
    with _log_buffers_lock:
        for buffer in _log_buffers.values():
            buffer.flush()


def log_message(message, log_file='last_rev_certs.log', buffered=True):
    """
    Log a message to file with timestamp.
    
    Args:
        message: Message to log (string or bytes)
        log_file: Path to log file
        buffered: If True, use buffering (high performance); if False, write immediately
    
    Note: When using buffered=True, call flush_all_log_buffers() before program exit
          to ensure all messages are written.
    """
    buffer = get_log_buffer(log_file, buffered=buffered)
    
    if buffer:
        # Use buffered logging
        buffer.add(message)
    else:
        # Use immediate logging (original behavior)
        if isinstance(message, bytes):
            message = message.decode('utf-8', errors='replace')
        
        timestamp = datetime.datetime.now().strftime('%d-%b-%Y %H:%M:%S')
        log_line = "[{}] {}\n".format(timestamp, message)
        
        with open(log_file, 'a') as f:
            f.write(log_line)

def load_config(config_name='config'):
    """
    Load configuration from JSON file.
    
    Args:
        config_name (str): Name of config file without extension (default: 'config')
                          Will load from config/{config_name}.json
    """
    print(f"start of load_config def for {config_name}")
    
    script_dir = Path(__file__).parent
    config_dir = script_dir / "config"
    config_file = config_dir / f"{config_name}.json"
    config = None
        
    if not config_file.exists():
        raise FileNotFoundError(f"Configuration file not found: {config_file}")
    
    if config_file.stat().st_size == 0:
        raise ValueError(f"Configuration file is empty: {config_file}")
    
    try:
        with open(config_file, 'r') as f:
            config = json.load(f)
    except json.JSONDecodeError as e:
        myError = f"Invalid JSON in config file {config_file}: {e}"
        print(myError)
        raise ValueError(myError)
    except OSError as e:
        myError = f"Error reading config file {config_file}: {e}"
        print(myError)
        raise OSError(myError)
   
    print(f"end of load_config def for {config_name}")
    return config

def split_list(lst, chunk_size=999):
    chunks = []
    
    # Check if the list is greater than the chunk size
    if len(lst) > chunk_size:              
        # Calculate the number of chunks required
        num_chunks = (len(lst) + chunk_size - 1) // chunk_size  # Ceiling division

        # Split the list into chunks of size chunk_size
        for i in range(num_chunks):
            # Calculate the start and end indices for the current chunk
            start_idx = i * chunk_size
            end_idx = (i + 1) * chunk_size
            
            # Slice the original list using the calculated indices and append the chunk to the list of chunks
            chunk = lst[start_idx:end_idx]
            chunks.append(chunk)
    else:
        # If the list is smaller than or equal to the chunk size, return the original list as a single chunk
        chunks = [lst]

    return chunks

def undefined_print(word):
    if word is None:
        return "CERTMAN UNDEFINED"
    return word

def remove_non_breaking_space(stringvar):
    return stringvar.replace(u'\xa0',u' ')

def parse_date(input_date_str):
    
    if input_date_str is None or input_date_str == '':
        raise ValueError("Input date string is invalid")
    
    try:
        date_input = datetime.datetime.strptime(input_date_str, '%d-%b-%Y %H:%M:%S')
    except ValueError:
        raise ValueError("Invalid date format. Date should be in the format t 'dd-mon-yyyy hh:mm:ss'")
    
    return date_input

def convert_to_date_only(date_input):
    
    input_date = parse_date(date_input)

    return input_date.strftime('%d-%b-%Y')

def format_results_html(self, header, rows, table_style="professional"):
    """Format query results as HTML table string"""
    if not rows:
        return "<p>No results found.</p>"

    # Define table styles
    styles = {
        "professional": {
            "table": "border-collapse: collapse; width: 100%; font-family: Arial, sans-serif; margin: 20px 0;",
            "th": "background-color: #4CAF50; color: white; padding: 12px; text-align: left; border: 1px solid #ddd;",
            "td": "padding: 8px; border: 1px solid #ddd;",
            "tr_even": "background-color: #f2f2f2;",
            "tr_odd": ""
        },
        "simple": {
            "table": "border-collapse: collapse; font-family: Arial, sans-serif;",
            "th": "background-color: #f0f0f0; padding: 8px; border: 1px solid #ccc;",
            "td": "padding: 6px; border: 1px solid #ccc;",
            "tr_even": "",
            "tr_odd": ""
        },
        "modern": {
            "table": "border-collapse: collapse; width: 100%; font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif; box-shadow: 0 2px 8px rgba(0,0,0,0.1);",
            "th": "background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); color: white; padding: 15px; text-align: left; border: none;",
            "td": "padding: 12px; border-bottom: 1px solid #eee;",
            "tr_even": "background-color: #f8f9fa;",
            "tr_odd": "background-color: white;"
        }
    }

    style = styles.get(table_style, styles["professional"])

    # Start building HTML
    html_parts = []
    html_parts.append(f'<table style="{style["table"]}">')

    # Header
    html_parts.append('<thead>')
    html_parts.append('<tr>')
    for col in header:
        html_parts.append(f'<th style="{style["th"]}">{str(col)}</th>')
        html_parts.append('</tr>')
        html_parts.append('</thead>')

    # Body
    html_parts.append('<tbody>')
    for i, row in enumerate(rows):
        row_style = style["tr_even"] if i % 2 == 0 else style["tr_odd"]
        html_parts.append(f'<tr style="{row_style}">')
        for cell in row:
            # Handle None values and convert to string
            cell_value = "" if cell is None else str(cell)
            html_parts.append(f'<td style="{style["td"]}">{cell_value}</td>')
        html_parts.append('</tr>')
    html_parts.append('</tbody>')

    html_parts.append('</table>')

    return ''.join(html_parts)
