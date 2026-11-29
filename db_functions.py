# 29.11 начинаем потихоньку перетаскивать функции для работы с БД в отдельный файл для порядка...

import psycopg2
from psycopg2.extras import execute_values


# =-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-= #
#   ------------  D B   F U N C T I O N S  --------------   #
# =-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-= #


# <><><><><><><><><><><><><><><><>
# ---   UTILS: общие функции   ---
# <><><><><><><><><><><><><><><><>

def update_launches_table(db_params, table_name, script_name, was_it_ok, items_num):
    '''
    Обновляем данные по запуску скрипта script_name
    - was_it_ok - успешно ли всё прошло (в начальной версии всё в одну кучу - и коннект, и траблы с парсингом, не важно)
    - items_num - сколько брифов\статей парсили
    '''
    try:
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()
        query = f"""
            INSERT INTO {table_name} (
                script_name, is_success, items_num
            )
            VALUES %s
        """
        execute_values(cursor, query, ((script_name, was_it_ok, items_num),))
        conn.commit()
    except Exception as e:
        print(f"Произошла ошибка: {e}")
        if conn:
            conn.rollback()
        return False
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()
            
    return True


# --- выдаём данные из лога запусков отдельных скриптов ---
def get_launch_log(db_params, table, script_name='_all', num_rows=1):
    '''
    Забираем последние num_rows записей из таблички логов запусков 
    для скрипта script_name
    По дефолту выдаём данные для всех скриптов, но ОДНУ строку.
    Если указан скрипт - только дату, успешность и число забираемых статей\новостей
    '''
    try:
        results = None
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()
    
        if script_name == '_all':
            query = f"""
            SELECT * FROM {table}
            ORDER BY launch_date DESC
            LIMIT %s
            """
            cursor.execute(query, (num_rows, )) 
        else:
            query = f"""
                SELECT launch_date, is_success, items_num
                FROM {table}
                WHERE script_name = %s
                ORDER BY launch_date DESC
                LIMIT %s
            """           
            cursor.execute(query, (script_name, num_rows))
        
        results = cursor.fetchall()
        conn.commit()        
    except Exception as e:
        print(f"Не удалось получить данные из лога запусков в таблице {table}.\nПроизошла ошибка: {e}")
        if conn:
            conn.rollback()
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()
            
    return results


# ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
# --   для скрипта по обработке полных статей   --
# vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv


# ----- забираем id и урлы статей, по которым нет полной инфы -----

# "базового" урла нам здесь не понадобится - будем забирать урл из БД
# могли бы использовать только id, но так чуть удобнее...

def get_last_n_urls(db_params, table_name, n_articles) -> list:
    '''
    Забираем ещё не обработанные брифы - то есть те, в которых флаг has_full_text
    стоит в фолс
    '''
    print(f'Подключаемся к таблице {table_name}, чтобы забрать {n_articles} записей без полного текста...')
    # апд26.11 всего 1 условие - и мёртвые урлы больше не тревожим ...AND inaccessible = FALSE
    try:
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()
        sql_query = f'''
        SELECT article_id, url FROM {table_name}
        WHERE has_full_text = FALSE AND inaccessible = FALSE
        ORDER BY published_at ASC
        LIMIT {n_articles}
        '''
        cursor.execute(sql_query)
        raw_data = cursor.fetchall()
        print(f'☑ Успешно получено записей: {len(raw_data)}')
    except Exception as e:
        print(f'Не удалось подключиться или выполнить запрос в БД, таблица {table_name}. Ошибка {e}')
        return None
    finally: # при любом исходе - дверь за собой закрываем
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()

    return raw_data



