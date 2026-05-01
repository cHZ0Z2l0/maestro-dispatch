import cx_Oracle
import socket
import os
from pathlib import Path

class DBObj:
    def __init__(self, username, password, dsn):
        self.username = username
        self.password = password
        self.dsn = dsn
        self.connection = None
    
    def connect(self):
        try:
            self.connection = cx_Oracle.connect(user=self.username, password=self.password, dsn=self.dsn)
        except cx_Oracle.DatabaseError as e:
            error, = e.args
            print("Failed to connect to Oracle database:", error.message)
            raise
    
    def disconnect(self):
        if self.connection:
            self.connection.close()
            print("Disconnected from Oracle Database")
            
    def load_sql_query(self, query_name, sql_directory="sql"):
        """Load SQL query from file"""
        script_dir = Path(__file__).parent
        sql_file = script_dir / sql_directory / f"{query_name}.sql"
        
        if not sql_file.exists():
            raise FileNotFoundError(f"SQL file not found: {sql_file}")
        
        with open(sql_file, 'r', encoding='utf-8') as f:
            return f.read().strip()
    
    def execute_sql_file(self, query_name, return_results=True, params=None, sql_directory="sql"):
        """Load and execute SQL query from file"""
        query = self.load_sql_query(query_name, sql_directory)
        return self.execute_query(query, return_results, params)
    
    def _is_select_query(self, query):
        """
        Check if a query is a SELECT query by looking at the first SQL keyword
        (ignoring comments and whitespace)
        """
        # Remove SQL comments and whitespace
        lines = query.split('\n')
        clean_query = ''
        
        for line in lines:
            # Remove -- style comments
            if '--' in line:
                line = line[:line.index('--')]
            # Remove /* */ style comments (simple approach)
            if '/*' in line and '*/' in line:
                continue
            clean_query += line + ' '
        
        # Get first keyword
        clean_query = clean_query.strip().upper()
        
        # Check if it's a SELECT query (including CTEs with WITH)
        return clean_query.startswith('SELECT') or clean_query.startswith('WITH')
            
    def execute_query(self, query, return_results=True, params=None):
        try:
            cursor = self.connection.cursor()
            if params is not None:
                cursor.execute(query, params)
            else:
                cursor.execute(query)
            if return_results:
                # Use improved SELECT detection
                if self._is_select_query(query):
                    header = [desc[0] for desc in cursor.description]
                    rows = cursor.fetchall()
                    #print(rows)
                    return header, rows
                else:
                    return cursor.rowcount
            else:
                print(f"{query} ==== executed successfully")
        except cx_Oracle.DatabaseError as e:
            error, = e.args
            print('Error executing query: ', error.message)
            raise
        finally:
            if cursor:
                cursor.close()
                
    def commit(self):
        try:
            self.connection.commit()
        except cx_Oracle.DatabaseError as e:
            error, = e.args
            print('Error committing',error.message)
            raise
    
    def rollback(self):
        """Rollback current transaction"""
        try:
            if self.connection:
                self.connection.rollback()
                print("Transaction rolled back")
        except cx_Oracle.DatabaseError as e:
            error, = e.args
            print('Error rolling back transaction:', error.message)
            raise
    
    def print_results_basic(self, header, rows):
        """Basic table printing without external dependencies"""
        if not rows:
            msg = "<p>No results found.</p>"
            print(msg)
            return msg
            
        table_style = "border-collapse: collapse; width: 100%; font-family: Arial, sans-serif; font-size: 12px;"
        th_style = "background-color: #4CAF50; color: white; padding: 4px 6px; text-align: left; border: 1px solid #ddd; font-size: 12px;"
        td_style = "padding: 2px 6px; border: 1px solid #ddd; font-size: 11px;"
        tr_even_style = "background-color: #f9f9f9;"
        tfoot_style = "font-style: italic; font-size: smaller;"
        
        retVal = []
        
        retVal.append(f'<table style="{table_style}">')
        
        # Print header
        retVal.append('<thead>')
        retVal.append('<tr>')
        for col in header:
            retVal.append(f'<th style="{th_style}">{str(col)}</th>')
        retVal.append('</tr>')
        retVal.append('</thead>')
        
        numberOfColumns = 0
        # Print rows
        retVal.append('<tbody>')
        for i, row in enumerate(rows):
            row_style = tr_even_style if i % 2 == 0 else ""
            retVal.append(f'<tr style="{row_style}">')
            for cell in row:                
                cell_value = "" if cell is None else str(cell)
                retVal.append(f'<td style="{td_style}">{cell_value}</td>')
                numberOfColumns = numberOfColumns + 1
            retVal.append('</tr>')
        retVal.append('</tbody>')
        retVal.append(f'<tfoot style="{tfoot_style}">')
        retVal.append('<tr>')
        retVal.append(f'<td colspan="{numberOfColumns}">')
        retVal.append(f'This script runs on a cron job at {socket.gethostname()} under this directory {os.getcwd()}')
        retVal.append('</td>')
        retVal.append('</tr>')
        retVal.append('</tfoot>')
        retVal.append('</table>')
        
        return ''.join(retVal)
