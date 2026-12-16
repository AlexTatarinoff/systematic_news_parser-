# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
#  ----- ФУНКЦИИ ПОЛУЧЕНИЯ ДАННЫХ ИЗ БД ИЛИ ИНЕТА -------
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

import ast
import time
import math
import random
import re
import regex
import requests
import seaborn as sns
import shutil
import subprocess
import sys
import json
import pandas as pd
import numpy as np
import logging
import psycopg2

import matplotlib.pyplot as plt
import matplotlib.font_manager as fm
import matplotlib.ticker as ticker
import matplotlib.patheffects as path_effects

from kaggle_secrets import UserSecretsClient
from matplotlib.ticker import FuncFormatter
from datetime import datetime, date, timezone, timedelta
from pathlib import Path
from itertools import cycle
from psycopg2.extras import execute_values

# наши работы дальше )
import config
from config_graphics import COLOR_THEMES, TB_COLORS

TB_CHANNELS = config.TABLE_NAME_CHANNELS
TB_ARTICLE_BRIEFS = config.TABLE_NAME_ARTICLES
TB_ARTICLE_CONTENT = config.TABLE_NAME_FULL_ARTICLES

UTC_ZONE = config.MSK

# для сохранения на гитхаб-"сайт"
GITHUB_USER = config.GITHUB_USER
REPO_NAME = config.REPO_NAME
TOKEN = config.TOKEN

# %% [code] {"execution":{"iopub.status.busy":"2026-12-15T03:32:08.224690Z","iopub.execute_input":"2026-12-15T03:32:08.225149Z","iopub.status.idle":"2026-12-15T03:32:08.231142Z","shell.execute_reply.started":"2026-12-15T03:32:08.225119Z","shell.execute_reply":"2026-12-15T03:32:08.230275Z"},"jupyter":{"outputs_hidden":false}}
def GetAuthorsNames(id_list, db_params) -> list:
    '''
    принимаем на вход список айдишников авторов,
    возвращаем список их имён
    '''

    conn = psycopg2.connect(**db_params)
    cursor = conn.cursor()
    sql_query = f'''
    SELECT authors_id, name
    FROM authors
    WHERE authors_id = ANY(%s);
    '''

    cursor.execute(sql_query, (id_list, ))
    conn.commit()
    raw_data = cursor.fetchall()

    if 'cursor' in locals(): cursor.close()
    if 'conn' in locals(): conn.close()
    return raw_data

# %% [code] {"jupyter":{"outputs_hidden":false},"execution":{"iopub.status.busy":"2026-12-15T03:32:08.232945Z","iopub.execute_input":"2026-12-15T03:32:08.233210Z","iopub.status.idle":"2026-12-15T03:32:08.407218Z","shell.execute_reply.started":"2026-12-15T03:32:08.233187Z","shell.execute_reply":"2026-12-15T03:32:08.406414Z"}}
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
#  ----- ФУНКЦИИ ПОЛУЧЕНИЯ ДАННЫХ ИЗ БД ИЛИ ИНЕТА -------
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~


# upd 13.11 Да, эта ф-ия по факту нам не нужна, если есть общий "забор"
#   данных по статьям... мы берём там сразу данные и айди...

# Достаём N айди статей из БД (ТОЛЬКО id)
# КСТАТИ, полезная функция, надо её вынести в отдельный файл "общих" функций...
# можно ещё дату возвращать, не только айдишник...
def GetArticlesID(db_params, n=1000000, date_from = None, date_to = None):
    '''
    Отдаём айди статей, можно забирать точное кол-во N, можно
    попросить id за указанный диапазон дат вида **год.месяц.день**
    ('2026.11.06')
    date_from - от какой даты...
    date_to - ...и по какую дату нужны статьи
    date_from д.б. МЕНЬШЕ date_to

    как видно по дефолтн. N, при вызове без аргументов мы выдадим
    примерно все айдишники - сделано специально
    '''
    conn = psycopg2.connect(**db_params)
    cursor = conn.cursor()

    # если нач. даты нет, берём данные за пару лет
    if date_from is None:
        date_from = (date.today() - timedelta(weeks=104))
    # если фин. даты нет, то это - сегодня!
    if date_to is None:
        date_to = date.today()

    # Приводим к типу date, если переданы строки
    try:
        if isinstance(date_from, str):
            date_from = datetime.strptime(date_from, '%Y.%m.%d').date()
        if isinstance(date_to, str):
            date_to = datetime.strptime(date_to, '%Y.%m.%d').date()
    except Exception as e:
        print('Ошибка парсинга дат:', e)

    # Если перепутаны границы диапазона, автоматически меняем их местами
    if date_from > date_to:
        date_from, date_to = date_to, date_from

    # Преобразуем объекты date/datetime в строку формата 'YYYY-MM-DD'
    date_from_str = date_from.strftime('%Y.%m.%d')
    date_to_str = date_to.strftime('%Y.%m.%d')

    # Используем параметризованный запрос для безопасности и корректного форматирования типов
    sql_query = '''
    SELECT article_id
    FROM articles_briefs
    WHERE published_at::date BETWEEN %s AND %s
    LIMIT %s;
    '''

    cursor.execute(sql_query, (date_from_str, date_to_str, n))
    conn.commit()
    ids = [item[0] for item in cursor.fetchall()]

    if 'cursor' in locals(): cursor.close()
    if 'conn' in locals(): conn.close()
    return ids


# ГЛАВНАЯ ФУНКЦИЯ по забиранию данных для анализа из БД

def GetArticlesData(
        db_params, n=None, date_from = None, date_to = None,
        tb_art_briefs=TB_ARTICLE_BRIEFS, tb_art_content=TB_ARTICLE_CONTENT,
        tb_channels=TB_CHANNELS, add_full_articles=False
        ):
    '''
    Отдаём необх. данные для анализа, можно забирать точное кол-во N, можно
    попросить статьи за указанный диапазон дат вида **год.месяц.день**
    ('2026.10.01'). При вызове без аргументов период == неделя от сегодняшнего дня (сегодня НЕ включ).
    Если указаны даты, то они ВКЛЮЧИТЕЛЬНО.
    date_from - от какой даты...
    date_to - ...и по какую дату нужны статьи
    date_from д.б. МЕНЬШЕ date_to

    Можно выбирать данные либо по посл. N=n, либо за период. Если в аргументах
    указаны и N, и период - приоритет будет за количеством - выдано будет
    N строк из базы, даты статей проигнорируются

    add_full_articles - надо ли включить полные тексты статей
    '''

    conn = psycopg2.connect(**db_params)
    cursor = conn.cursor()

    # поправки в запрос, в зависимости от того, нужен фултекст или нет
    if add_full_articles:
        full_art_text = 'ac.full_text,'
    else:
        full_art_text = ''
        
    # если фильтр - не кол-во статей, то берём данные за диапазон дат
    if n is None:
        # если нач. даты нет, берём данные за ПОСЛЕДНЮЮ НЕДЕЛЮ
            #если будет работать на серв. вне таймзоны UTC+3, вместо date.today() надо вот что:
            # datetime.now(timezone(timedelta(hours=UTC_ZONE))).date()
        # utc_p3 = timezone(timedelta(hours=UTC_ZONE))
        # 13.12 UTC_ZONE - в кэггле задали сразу как таймзону, а не число
        if date_from is None:
            # date_from = (date.today() - timedelta(days=7))
            date_from = datetime.now(UTC_ZONE).date() - timedelta(days=7)

        # если фин. даты нет, то это - сегодня! точн. ВЧЕРА включительно! решил сегодн. дату не включать по дефолту
        if date_to is None:
            date_to = datetime.now(UTC_ZONE).date() - timedelta(days=1)

        # Приводим к типу date, если переданы строки
        try:
            if isinstance(date_from, str):
                date_from = datetime.strptime(date_from, '%Y.%m.%d').date()
            if isinstance(date_to, str):
                date_to = datetime.strptime(date_to, '%Y.%m.%d').date()
        except Exception as e:
            print('Ошибка парсинга дат:', e)

        # Если перепутаны границы диапазона, автоматически меняем их местами
        if date_from > date_to:
            date_from, date_to = date_to, date_from

        # Преобразуем объекты datetime в строку формата 'YYYY-MM-DD'
        date_from_str = date_from.strftime('%Y.%m.%d')
        date_to_str = date_to.strftime('%Y.%m.%d')

        # в этот раз не будем напрягать Питон, а сразу приставим имена каналов вместо их id через sql-merge. Удобно! :)
        # ... и забирать айди каналов не будем, они не нужны, для агрегации имён достаточно

        # ВЕРНУЛ НАЗАД, дата за сегодня всё равно сохр. апд20.11 ВАЖНО! заменил between на полуоткрытый интервал, потому что по факту выходила на неделя, а 8 дней! сейчас точные 7, текущий день не считается
        sql_query = f'''
        SELECT ac.article_id, ab.authors_id, ab.title, {full_art_text} ab.published_at, ac.chars_count,
            ac.words_count, ac.images_count, ac.tags, ab.blog_id, ch.channel_name
        FROM {tb_art_content} as ac
        LEFT JOIN {tb_art_briefs} as ab ON ac.article_id = ab.article_id
        LEFT JOIN {tb_channels} as ch ON ab.channel_id = ch.channel_id
        WHERE ab.has_full_text = TRUE
            AND published_at::date BETWEEN %s AND %s;
;
        '''
        cursor.execute(sql_query, (date_from_str, date_to_str))

    # а иначе просто берём последние n статей и на даты не смотрим
    # N.B. в первом варианте мы фильтруем по датам - но реально сорт. по id выдаст правильную
    # картину - потому что иногда всплывают старые статьи под новой датой публикации, а вот id не обманешь.
    # не стал исправлять, всё-таки старые статьи будут набирать +новые голоса - пусть участвуют в стате заново
    else:
        sql_query = f'''
        SELECT ac.article_id, ab.authors_id, ab.title, {full_art_text} ab.published_at, ac.chars_count,
            ac.words_count, ac.images_count, ac.tags, ab.blog_id, ch.channel_name
        FROM {tb_art_content} as ac
        LEFT JOIN {tb_art_briefs} as ab ON ac.article_id = ab.article_id
        LEFT JOIN {tb_channels} as ch ON ab.channel_id = ch.channel_id
        WHERE ab.has_full_text = TRUE
        ORDER BY ac.article_id DESC
        LIMIT {n};
        '''
        cursor.execute(sql_query)

        date_from_str = None
        date_to_str = None

    conn.commit()
    raw_data = cursor.fetchall()

    if 'cursor' in locals(): cursor.close()
    if 'conn' in locals(): conn.close()

    # если дат не было - мы вычисляли их сами. тогда неплохо вернуть их,
    # чтобы код дальше знал период для анализа!
    return raw_data, (date_from_str, date_to_str)


# Опытным путём установили, что Спортс не выдаёт больше 50 результатов голосований
# для статей (51 - уже ошибка). Оок, пока сделаю запросы батчами по 10, чтобы не выдавать себя ))

def GetVotes(art_ids, verbose=False):
    '''
    Запрашиваем инфу по лайкам и дизлайкам для статей, делая ГЕТ-запросы
    на спортс батчами (чтобы не беспокоить).
    art_ids - список айдишников статей
    verbose - выводить ли прогресс
    '''

    def batch_generator(lst, n_batch=10):
        for i in range(0, len(lst), n_batch):
            yield(lst[i:i+n_batch])


    headers = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "application/json"
}

    url_votes = 'https://www.sports.ru/core/rate/list/'
    votes_data = {}

    try:
        with requests.Session() as session:
            session.headers.update(headers)
            if verbose: print('...обработано id статей:', end=' ')
            for counter, id_batch in enumerate(batch_generator(art_ids)):
                args_vote = {"filter":
                {
                "type": "post_id",
                "ids": id_batch
                }
                            }
                params = {"args": json.dumps(args_vote)}

                response = session.get(url_votes, params=params, timeout=7)
                votes_data.update(response.json())
                if verbose and counter % 10 == 0:
                    print(f'{counter*10}, ', end='')
                time.sleep(random.uniform(2, 4))

    except Exception as e:
        print(f'\nНе удалось получить данные по голосам. Ответ сервера: {response}\nОшибка:', e)

    return votes_data


def GetAuthorsNames(id_list, db_params) -> list:
    '''
    принимаем на вход список айдишников авторов,
    возвращаем список их имён
    '''

    conn = psycopg2.connect(**db_params)
    cursor = conn.cursor()
    sql_query = f'''
    SELECT authors_id, name
    FROM authors
    WHERE authors_id = ANY(%s);
    '''

    cursor.execute(sql_query, (id_list, ))
    conn.commit()
    raw_data = cursor.fetchall()

    if 'cursor' in locals(): cursor.close()
    if 'conn' in locals(): conn.close()
    return raw_data


def GetChannelsNames(db_params, channels_tb_name) -> dict:
    '''
    выдаём айди и названия каналов в виде словаря
    (всё, не нужно читать джсон из локального файлика!)
    '''

    conn = psycopg2.connect(**db_params)
    cursor = conn.cursor()

    sql_query = f'''
    SELECT * FROM {channels_tb_name};
    '''
    cursor.execute(sql_query)
    conn.commit()
    channels_dict = dict(cursor.fetchall())

    if 'cursor' in locals(): cursor.close()
    if 'conn' in locals(): conn.close()

    return channels_dict


# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# ------ ФУНКЦИИ СОХРАНЕНИЯ ДАННЫХ В ТАБЛИЧКИ HTML -------
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~


# ОСНОВНАЯ ф-ия, самая симпатичная, с "прогресс-барами" для чисел в столбцах
# ...основная механика - от ИИ с моими правками, идея и дизайн мой

def save_table_with_bars(df, path='table_with_bars.html', caption='',
                         exclude_cols=[], url_cols=[], pastepic=None,
                         decimals=2, bar_width=170, tb_colors=TB_COLORS['bluey'],
                         undertext=''):
    '''
    Рисует таблицу: числовые колонки получают полосы со своим градиентом.
    caption - заголовок таблицы, отображается в <h2> перед ней
    exclude_cols - колонки, для которых "прогрессбары" не нужны
    url_cols - колонки с урлами, которые надо отобразить как активные гиперссылки!
    pastepic - если тут передаётся название файла картинки, мы её вставляем после таблички
    undertext - текст, который вставляем под табл. и картинкой

    На выходе: адрес (путь) сохранённого хтмл-файла
    '''

    # ---------- цвета градиента ----------
    try:
        LIGHT = tb_colors['pg_light']
        SATUR = tb_colors['pg_satur']
    except Exception as e:
        print('БЫВАЕТ: не нашли словаря для цветовой темы хтмл-табличек, используем дефолтные значения')
        LIGHT = '#D6EAF8'
        SATUR = '#1A5CAB'

    # --- вспомогательные функции ---
    def _hex_to_rgb(h):
        h = h.lstrip('#')
        return tuple(int(h[i:i+2], 16) for i in (0, 2, 4))

    def _blend(c1, c2, t):
        """Смешивает цвета c1 -> c2 при t от 0 до 1."""
        return tuple(round(a + (b - a) * t) for a, b in zip(c1, c2))

    def _bar_html(val, col_max, decimals, bar_width=170):
        """Полоса: ширина и цвет зависят от val относительно максимума СВОЕЙ колонки."""
        C1, C2 = _hex_to_rgb(LIGHT), _hex_to_rgb(SATUR)

            # NaN: рисовать нечего, оставляем как есть
        # АПД. Код НЕ ПОЙМАЛ нашу NA type,заменили...
        # if val is None or (isinstance(val, float) and math.isnan(val)):
        #     return f'<span class="nanvalue">NaN</span>'

            # NaN / NA / None — рисовать нечего
        if pd.isna(val):
            return '<span class="nanvalue">NaN</span>'

        t = 0 if col_max == 0 else min(max(float(val) / col_max, 0.0), 1.0)
        color = '#%02X%02X%02X' % _blend(C1, C2, t)
        if isinstance(val, (int, np.integer)):
            decimals = 0
        num = f'{val:.{decimals}f}'.replace('.', ',')
        return (
            f'<div class="barcell">'
            f'<span class="barvalue">{num}</span>'
            f'<div class="bartrack" style="width:{bar_width}px;">'
            f'<div class="barfill" style="width:{t*100:.1f}%; background-color:{color};"></div>'
            f'</div></div>'
        )
    # --- ------------------------ ---

    numeric_cols = [c for c in df.select_dtypes(include='number').columns
                    if c not in exclude_cols]
    # col_max = {c: df[c].max() for c in numeric_cols}
    col_max = {c: (df[c].max(skipna=True) if df[c].notna().any() else 0) for c in numeric_cols}

    if url_cols is None:
        url_cols = []
    elif isinstance(url_cols, str):
        url_cols = [url_cols]
    else:
        url_cols = list(url_cols)

    ths = ''.join(f'<th>{c}</th>' for c in df.columns)
    rows = []
    for _, r in df.iterrows():
        tds = []
        for c in df.columns:
            if c in numeric_cols:
                tds.append(f'<td>{_bar_html(r[c], col_max[c], decimals, bar_width)}</td>')
            elif c in url_cols:
                # значение может быть NaN — не делаем из него битую ссылку
                if pd.isna(r[c]) or str(r[c]).strip() == '':
                    tds.append('<td class="tagcell"></td>')
                else:
                    url = str(r[c]).strip()
                    tds.append(f'<td class="tagcell"><a href="{url}" target="_blank">{url}</a></td>')
            else:
                tds.append(f'<td class="tagcell">{r[c]}</td>')
        rows.append('<tr>' + ''.join(tds) + '</tr>')

    # если попросили вставить картинку, скинув её путь, вставляем!
    if pastepic:
        html_pastepic = f'''<br>
<img src="{pastepic}" width="55%" height="55%">'''
    else:
        html_pastepic = ''

    if undertext:
        html_undertext = f'''
<div class='undertext'>{undertext}</div>
'''
    else:
        html_undertext = ''

    html = f"""<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="utf-8">
<title>Аналитические данные</title>
<style>
  @import url('https://fonts.googleapis.com/css2?family=Roboto+Condensed:wght@300;400;700&display=swap');
  body {{
    font-family: 'Roboto Condensed', sans-serif, system-ui, -apple-system, 'Segoe UI', Arial;
    background: #fafafa;
    padding: 20px;
  }}
  table.web-table {{
    border-collapse: collapse;
    background: #fff;
    box-shadow: 0 1px 3px rgba(0,0,0,.08);
  }}
  .web-table th {{
    background-color: #f4f6f8;
    border: 1px solid #dee2e6;
    padding: 10px 14px;
    font-weight: 600;
    text-align: left;
    font-size: 20px;
  }}
  .web-table td {{
    border: 1px solid #dee2e6;
    padding: 6px 14px;
    font-size: 14px;
    vertical-align: middle;
  }}
  .web-table tr:hover td {{ background-color: #f1f3f5; }}
  .tagcell {{
    white-space: nowrap;
    font-family1: 'Consolas', 'Menlo', monospace;
    font-size: 13px;
  }}
  .barcell {{ display: flex; align-items: center; gap: 10px; }}
  .barvalue {{
    min-width: 52px;
    text-align: right;
    font-variant-numeric: tabular-nums;
    color: #333;
    font-size: 14px;
  }}
  .nanvalue {{
  color: #b0b0b0;
  font-style: italic;
  font-size: 13px;
}}
  .bartrack {{
    height: 16px;
    background-color: #edf2f7;
    border-radius: 4px;
    overflow: hidden;
  }}
  .barfill {{ height: 100%; border-radius: 4px; }}
  .tagcell a {{ color: {tb_colors.get('url_color')}; text-decoration: none; font-weight: 600; }}
  .tagcell a:hover {{ text-decoration: underline; }}

  .undertext {{
    margin-top: 30px;
    color: #777777;
    font-size: 14px;
    line-height: 1.4
}}

</style>
</head>
<body>
<h2>{caption}</h2>
<table class="web-table">
  <thead><tr>{ths}</tr></thead>
  <tbody>{''.join(rows)}</tbody>
</table>
{html_pastepic}
{html_undertext}
</body>
</html>"""

    with open(path, 'w', encoding='utf-8') as f:
        f.write(html)

    return path


# -------- простейший вариант --------

def df_to_html(df, name=None, style=None):
    '''
    сохраняем наши датафреймы как симпатичные таблички,
    которые можно просто открыть в браузере
    '''

    date_time_str = datetime.now(UTC_ZONE).strftime("%m_%d-%H_%M")
    if name is None:
        name = f'{date_time_str}.html'
    else:
        name = f'{name}_{date_time_str}.html'

    try:
        with open(name, "w") as fp:
            df.to_html(fp)
    except:
        logging.exception('Не удалось записать файл', name) # надо потихоньку переходить к логам вместо принтов

    return name


# ----- собираем файлы html в один, нужно для full репорта по каналам -----

def merge_html_files(tb_paths, output_path='merged_report.html', main_caption='Собранные файлы', verbose=False):
    """Собирает HTML-файлы в один.
    Из первого файла берём стили (всё до </head> включительно),
    из каждого — содержимое <body>."""

    # --- стили берём из первого файла ---
    with open(tb_paths[0], 'r', encoding='utf-8') as f:
        to_cut_styles = f.read()

    m_head = re.search(r'(.*?)</head>', to_cut_styles, flags=re.S | re.I)
    head_part = m_head.group(1) if m_head else ''

    # --- собираем body из всех файлов ---
    body_parts = []
    for fpath in tb_paths:
        with open(fpath, 'r', encoding='utf-8') as f:
            html = f.read()
        m_body = re.search(r'<body[^>]*>(.*?)</body>', html, flags=re.S | re.I)
        body_parts.append(m_body.group(1) if m_body else html)

    # --- склеиваем каркас ---
    merged = f'''{head_part}</head>
<body>
<h1>{main_caption}</h1>
{'<br>'.join(body_parts)}
</body>
</html>'''

    try:
        with open(output_path, 'w', encoding='utf-8') as f:
            f.write(merged)
        if verbose:
            print(f'Общий файл успешно собран из {len(body_parts)} файлов')
    except Exception as e:
        print('ВАЖНО: не получилось сохранить топ-статьи по всем каналам.\n...ошибка:', e)
        output_path = None

    return output_path


# отдельная универсальная функция сохранения чартов и тэйблов

def saving_results(
        chart=None, table=None, date_from=None, date_to=None, output_folder=None,
        chart_fname_prefix='chart', table_fname_prefix='table',
        caption_table = '',
        exclude_cols=[], url_cols=[], bar_width=170, tb_colors=TB_COLORS['bluey'],
        undertext=''
        ):
    '''

    НА ВХОД:
    chart - объект Матплотлиба
    table - дфрейм
    chart_fname_prefix - префикс имени для файла графика, по дефолту chart -
        имя в итоге будет навроде chart(11.01-11.08)_11_09-2_30.png
    caption_table - заголовок таблички (подпись сверху, ofc)

    exclude_cols - какие столбцы не надо оформлять как прогресс-бары, если
        мы сохраняем таблицу

    НА ВЫХОД:
    tuple из путей для файла картинки и файла таблички
    '''

    if chart is None and table is None:
        print('КРИТИЧНО: не переданы ни график, ни таблица. Сохранение произведено не будет')
        return

    if not output_folder:
        print(f'БЫВАЕТ: Папка для сохранения графика (путь: {output_folder}) не задана, сохраняем в текущую...')
        output_folder = ''
    else:
        full_path = Path.cwd() / output_folder
        if not full_path.exists():
            print(f"Пробуем создать папку для сохранения отчётов здесь: {full_path}")
            # ну а вдруг нет разрешения на создание папок у нас...
            try:
                Path(full_path).mkdir(parents=True)
                if full_path.exists():
                    print('...папка успешно создана!')
            except Exception as e:
                print('БЫВАЕТ: не удалось создать папку по пути', full_path)
                output_folder = ''


    # забираем сейчашное время в +3 UTC (для имён файлов)
    # сделал сохранения в папки вида год-месяц-день, поэтому дублировать в
    # именах файлов не будем... оставлю пока час и минуты like this: h09m19
    date_time_str = datetime.now(UTC_ZONE).strftime("h%Hm%M")

    # на случай, когда нужна только табличка и вставлять картинку в неё не надо
    #  updeit А также оченно полезно вернуть эти пути, посему инициализируем Ноунами
    fpath = None
    fpath_tb = None
    filename_chart = None
    filename_table = None

    if chart is not None:
        filename_chart = f'{chart_fname_prefix}({date_from}-{date_to})_{date_time_str}.png'
        fpath = Path(output_folder) / filename_chart
        try:
            # сохраняем график картинкой
            plt.savefig(fpath, dpi=200, bbox_inches='tight')
        except Exception as e:
            print(f'ВАЖНО: Не получилось сохранить график {filename_chart}, \nошибка: {e}')

    if table is not None:
        filename_table = f'{table_fname_prefix}({date_from}-{date_to})_{date_time_str}.html'
        fpath_tb = Path(output_folder) / filename_table
        try:
            # сохраняем и указываем, что в хтмл включим график-картинку (если её передавали)!
            save_table_with_bars(
                table, path=fpath_tb, caption=caption_table,
                pastepic=filename_chart, exclude_cols=exclude_cols, url_cols=url_cols,
                bar_width=bar_width, tb_colors=tb_colors, undertext=undertext
                )
        except Exception as e:
            print(f'ВАЖНО: Не получилось сохранить табличку {filename_table}, \nошибка: {e}')
            print(traceback.format_exc())

    return (filename_chart, filename_table)


# ========================================================
# ------= ФУНКЦИИ ОТОБРАЖЕНИЯ И СОХРАНЕНИЯ ГРАФИКИ =------
# ========================================================


# ----- гистограммы по числовым параметрам -----

def draw_histograms(df, hue=None, ncols=3, date_from=None,
                         date_to=None, fname_prefix='histograms', saving=False, output_folder=None):
    """
    Matplot-часть взята у иишки с некот. изменениями
    Рисует стилизованные гистограммы всех числовых колонок датафрейма.

    hue      — опционально: имя категориальной колонки для раскраски по группам
    ncols    — сколько графиков в ряду
    """

    ACCENT = '#1A5CAB'
    GRID = '#e8eaed'
    TEXT = '#2b2f36'
    num_cols = df.select_dtypes(include='number').columns.tolist()
    n = len(num_cols)
    nrows = math.ceil(n / ncols)

    sns.set_theme(style='white', rc={
        'font.family': 'monospace',
        'axes.edgecolor': GRID,
        'axes.labelcolor': TEXT,
        'xtick.color': '#6b7280',
        'ytick.color': '#6b7280',
        'axes.titlecolor': TEXT,
    })

    fig, axes = plt.subplots(nrows, ncols, figsize=(5.8 * ncols, 3.3 * nrows))
    axes = np.atleast_1d(axes).ravel()

    colors = sns.color_palette('crest', n)

    for i, col in enumerate(num_cols):
        ax = axes[i]
        x = df[col].dropna()   # NaN-ы игнорируем — не падаем на пропусках

        sns.histplot(
            x=x, ax=ax,
            bins=40,
            stat='percent',
            hue=df[hue] if hue else None,
            palette='muted' if hue else None,
            legend=bool(hue),
            color=None if hue else colors[i],
            edgecolor='white',        # тонкая белая кромка столбиков
            linewidth=0.6,
            alpha=0.85,
        )

        ax.set_title(col, fontsize=13, fontweight='bold', loc='left', pad=10)
        ax.set_xlabel('')
        ax.set_ylabel('Процент', fontsize=10, color='#6b7280')
        ax.grid(axis='y', color=GRID, lw=0.8)
        ax.set_axisbelow(True)
        # чистые края: верх и право без рамки
        for s in ('top', 'right'):
            ax.spines[s].set_visible(False)
        ax.spines['left'].set_color(GRID)
        ax.spines['bottom'].set_color(GRID)

    # прячем пустые ячейки сетки, если число графиков не делится на ncols
    for j in range(n, len(axes)):
        axes[j].set_visible(False)

    fig.tight_layout()
    chart_path = None
    if saving:
        chart_path = saving_results(
            chart=fig, date_from=date_from, date_to=date_to, output_folder=output_folder,
            chart_fname_prefix=fname_prefix
        )
        plt.close('all')
    else:
        plt.show()

    return chart_path
    

def draw_authors_mean_articles(
        agg_productivity, mean_art_count=None, date_from=None, date_to=None, coltheme=COLOR_THEMES.get('DarkBlue'),
        saving=False, output_folder=''
        ):
    '''
    функция отрисовывает данные по среднему числу статей и среднему объёму
    (сколько слов в статьях). механика matplotlib иишная, оформление моё.

    date_from, date_to - период анализа, нужен для подписи и названия файла
    saving - надо ли сохранять картинку (в .png)
    '''

    if date_from == None or date_to == None:
        xlabel_text = f'*полный период не указан'
    else:
        xlabel_text = f'*за период {date_from} - {date_to}'


    fig, ax = plt.subplots(figsize=(7, 5), dpi=160)
    fig.patch.set_facecolor(coltheme.get('fig_facecolor'))      # Фон самого рисунка (за пределами осей)
    ax.patch.set_facecolor(coltheme.get('ax_facecolor'))       # Фон области графика (под столбцами)

    # Подготовка данных
    x = np.arange(len(agg_productivity))
    y = np.arange(agg_productivity['articles_count'].max()+1)

    ids = agg_productivity['author_name'].astype(str)

    # Цвета
    color_main = coltheme.get('color_main')
    color_sec = coltheme.get('color_sec')

    # 1. Рисуем основной столбец (количество статей)
    # Это "полка", на которой лежит второй показатель
    bars_main = ax.bar(x, agg_productivity['articles_count'],
                        color=color_main, width=0.6, label='Кол-во статей', edgecolor='none')

    # 2. Рисуем второй столбец (нормированная глубина)
    # Он будет лежать поверх первого. Если words_share = 1.0, он будет той же высоты.
    # Если меньше — будет ниже.
    bars_sec = ax.bar(x, agg_productivity['words_bar_normed'], color=color_sec, width=0.5, alpha=1,label='Объём текстов (доля от максимума группы)', edgecolor='none')

    # --- Оформление ---
    ax.set_title(
        'Продуктивность авторов и относительный объём контента*',
        fontsize=coltheme.get('title_fontsize'), pad=30, fontweight='bold', color=coltheme.get('title_color'))
    ax.set_ylabel('Количество статей', fontsize=coltheme.get('ylabel_fontsize'), color=coltheme.get('ylabel_color'))
    ax.set_xlabel(
        xlabel_text,
        fontsize=coltheme.get('xlabel_fontsize'),
        color=coltheme.get('xlabel_color'), loc='right'
        )

    # Подписи оси X с наклоном
    ax.set_xticks(x)
    ax.set_xticklabels(ids, rotation=55, ha='right', color=coltheme.get('xticklabels_color'), fontsize=9)
    # Ограничиваем количество делений (например, максимум 10 штук) - ЭТО ЧТОБЫ КАШИ НА ШКАЛЕ НЕ БЫЛО, КОГДА СТАТЕЙ ЗА 50...
    # integer=True гарантирует, что на оси не появятся дробные числа вроде 2.5 статей
    ax.yaxis.set_major_locator(ticker.MaxNLocator(nbins=10, integer=True))
    # Стиль применяем через tick_params (так не затираются значения)
    ax.tick_params(axis='y', colors=coltheme.get('yticklabels_color'), labelsize=8)

    # Добавляет 15% свободного пространства сверху
    ax.margins(y=0.15)

    # добавим среднее (или медиану)
    if mean_art_count:
        ax.axhline(y=mean_art_count, color=coltheme.get('medianline_color'), linewidth=1.5, linestyle='-.', label=f'Статей на автора, среднее: {mean_art_count:.1f}')

    # Сетка только по Y
    ax.grid(axis='y', linestyle='--', alpha=0.2, linewidth=0.8)
    ax.grid(False, axis='x')   # ← явно гасим вертикальную сетку
    ax.set_axisbelow(True)

    # Убираем лишние рамки
    ax.spines['top'].set_visible(False)
    ax.spines['right'].set_visible(False)

    # Сделать линии осей "белыми"
    for spine in ax.spines.values():
        spine.set_color(coltheme.get('axspines_color'))
    ax.tick_params(axis='y', colors=coltheme.get('ytick_color'))
    ax.tick_params(axis='x', colors=coltheme.get('xtick_color'))

    # Добавляем точные цифры на столбцы
    # Для основного столбца (статьи)
    ax.bar_label(bars_main, fmt='%d', padding=4, fontweight='bold', color=coltheme.get('barlabel_color'), fontsize=8)

    # Легенда
    leg = ax.legend(loc='upper right', frameon=True)

        # Настраиваем рамку и фон
    frame = leg.get_frame()
    frame.set_facecolor(coltheme.get('legend_facecolor'))
    frame.set_edgecolor(coltheme.get('legend_edgecolor'))    # Серая обводка для контраста
    frame.set_alpha(0.7)             # Прозрачность фона

    for text in leg.get_texts():
        text.set_color(coltheme.get('legend_color'))
        text.set_fontsize(8)

    plt.tight_layout()

    res_path = None
    if saving:
        try:
            res_path = saving_results(
                    chart=plt, date_from=date_from, date_to=date_to, output_folder=output_folder,
                    chart_fname_prefix='aut_art_num'
                    )

        except Exception as e:
            print(f'Не получилось сохранить график по среднему числу статей и среднему объёму,\nошибка: {e}')
        plt.close()
    else:
        plt.show()

    return res_path


def stat_articles_by_channel(df_articles, topN=7, date_from=None, date_to=None, coltheme='blues',
        saving=False, output_folder=None):

    '''
    калькулируем и рисум\выдаём табличку по количеству
    статей на каждый канал
    на входе - общий датафрейм со статьями, главное, чтобы
    там были колонки article_id и channel_name

    date_from, date_to - чисто для подписи, выборка по этим датам не делается,
    учитываются все данные из переданного дф!
    '''

    try:
        font_name = 'Roboto Condensed'
        plt.rcParams['font.family'] = 'Roboto Condensed'
    except Exception as e:
        print('БЫВАЕТ: не получилось выбрать шрифт Roboto, ошибка:\n', e)
        font_name = 'monospace'

    sns.set_theme(style="whitegrid", font=font_name)

    # topN (Топ-7 по дефолту) каналов по количеству статей
    all_channels = (df_articles.groupby('channel_name', as_index=False)['article_id']
                    .count()
                    .sort_values(by='article_id', ascending=False))

    top_channels = all_channels[:topN]

    values = top_channels['article_id']
    labels = top_channels['channel_name']
    legend_labels = [f'{l} • {v}' for l, v in zip(labels, values)]
    total_articles_num = values.sum()  # это сумма по топ-7
    total_articles_all = len(df_articles)  # всего статей

    if coltheme == 'blues':
        # более традиционное
        colors = sns.color_palette("Blues_r", n_colors=len(values))
    elif coltheme == 'grays':
        # грейскейл с акцентом :)
        colors = sns.color_palette("Grays_r", n_colors=len(values))
    else:
        print(f'БЫВАЕТ: указана неизвестная цветовая тема ({coltheme}), применяем дефолтную')
        colors = sns.color_palette("Blues_r", n_colors=len(values))

    # Создание фигуры
    plt.figure(figsize=(6, 4), dpi=200)

    # Построение pie-диаграммы в «пончик»-стиле
    wedges, texts, autotexts = plt.pie(
        values,
        labels=None,
        autopct=lambda p: f'{p:.1f}%' if p >= 5 else '',  # проценты только от 5%
        startangle=90,
        counterclock=False,
        colors=colors,
        pctdistance=0.72,
        wedgeprops=dict(width=0.55, edgecolor='white', linewidth=2),
        textprops=dict(fontsize=10),
    )

    # Белые жирные проценты внутри сегментов
    for num, t in enumerate(autotexts):
        t.set_color('white')
        t.set_fontsize(9)
        t.set_fontweight('bold')

    # --- ВСТАВКА ОБЩЕГО ЧИСЛА В ЦЕНТР ---
    plt.text(
        0, 0.08,  # 25.11 подровнял все 3 "точки", выглядело криво с центром в нуле :)
        str(total_articles_num),
        ha='center',
        va='center',
        fontsize=28,
        fontweight='semibold',
        fontname=font_name,
        color='#3E94D1'
    )

    # Линия-разделитель между числами
    plt.plot([-0.23, 0.23], [-0.06, -0.06],
            color='#a6cbe3',
            linewidth=2,
            solid_capstyle='round')

    # Нижнее число: всего статей (светлее)
    plt.text(
        0, -0.18,
        f'({str(total_articles_all)})',
        ha='center', va='center',
        fontsize=12,
        # fontweight='semibold',
        fontname=font_name,
        color='#61B7CF'   # более светлый голубой
    )

    # Легенда со всеми названиями каналов
    plt.legend(
        wedges,
        legend_labels,
        title="Каналы • статьи",
        loc="center left",
        frameon=False,
        bbox_to_anchor=(0.92, 0, 0.5, 1),
        fontsize=12
    )

    # Заголовок в стиле гистограммы
    plt.title(f'Топ-{topN} спортивных каналов по количеству статей', fontsize=16, fontname=font_name, fontweight='semibold')
    plt.axis('equal')

    file_path = None
    if saving:
        try:
            dfhtml = all_channels.reset_index(drop=True).rename(columns={'channel_name':'канал (вид спорта)', 'article_id':'кол-во статей'})

            # сохраняем и указываем, что в хтмл включим график-картинку!
            # tab_path = save_table_with_bars(dfhtml, path=fpath_tb, caption=f'Количество статей по каналам за период {date_from}-{date_to}', pastepic='./'+filename_chart)

            file_path = saving_results(
                chart=plt, table=dfhtml, date_from=date_from, date_to=date_to, output_folder=output_folder,
                chart_fname_prefix='chart_arts_chan', table_fname_prefix='table_arts_chan',
                caption_table = f'Количество статей по каналам за период {date_from}-{date_to}',
                tb_colors=TB_COLORS['bluey']
            )
            plt.close()

        except Exception as e:
            print(f'ВАЖНО: Не получилось сохранить график {filename_chart} или табличку {filename_table}, \nошибка: {e}')

    else:
        plt.show()

    return file_path


# ------- СТИЛЬНЫЕ ОТРИСОВКИ ДЛЯ + И - СТАТЕЙ ОТ ИИШКИ -------
# ============================================================

# ----- theme 1: default temperatures -----
def draw_arts_dis_likes_v1(common_df, topN=3, date_from=None, date_to=None,
                           saving=False, output_folder=None,
                           fname_prefix='top_articles_lk_dslk'):
    '''
    симпатишно отрисовываем топ по лайкам и дизам с
    заголовками статей.
    тема #1, простая-дефолтная
    вся механика матплотлиба - иишная
    '''

    # ---------- 1. Агрегация ----------
    agg_df = (
        common_df.groupby(['article_id'], as_index=False)
        .agg(
            max_likes=('votes_likes', 'max'),
            max_dislikes=('votes_dislikes', 'max'),
            mean_total_votes=('votes_total', 'mean'),
        )
    )

    top_likes = (
        agg_df.sort_values(['max_likes', 'mean_total_votes'], ascending=False)
            .head(topN).copy()
    )
    top_dislikes = (
        agg_df.sort_values(['max_dislikes', 'mean_total_votes'], ascending=False)
            .head(topN).copy()
    )

    # ---------- 2. Названия статей ----------
    title_map = (
        common_df.set_index('article_id')['title']
    )
    top_likes['title'] = top_likes['article_id'].map(title_map).fillna('Без названия')
    top_dislikes['title'] = top_dislikes['article_id'].map(title_map).fillna('Без названия')

    # Глобальные максимумы для нормировки
    max_l = agg_df['max_likes'].max() if agg_df['max_likes'].max() > 0 else 1.0
    max_d = agg_df['max_dislikes'].max() if agg_df['max_dislikes'].max() > 0 else 1.0

    # ---------- 2.1. Средние значения по ВСЕМ статьям ----------
    mean_likes_abs = common_df['votes_likes'].mean()
    mean_dislikes_abs = common_df['votes_dislikes'].mean()

    mean_likes_pct = (mean_likes_abs / max_l) * 100.0
    mean_dislikes_pct = (mean_dislikes_abs / max_d) * 100.0

    color_like    = '#2E6DB4'
    color_dislike = '#C8423B'
    color_mean    = '#B0B0B0' # Светло-серый для линии

    # ---------- 3. Создание фигуры ----------
    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(13, 9), sharex=True)
    fig.subplots_adjust(hspace=0.15)

    # ---------- Функция для отрисовки ----------
    def draw_panel(ax, df, sort_col, title_text, ascending, mean_pct, mean_abs, is_likes):
        df = df.sort_values(sort_col, ascending=ascending).reset_index(drop=True)

        likes = df['max_likes'].to_numpy(dtype=float)
        dislikes = df['max_dislikes'].to_numpy(dtype=float)
        titles = df['title'].astype(str).to_numpy()
        y = np.arange(len(df))

        likes_pct = likes / max_l * 100.0
        dislikes_pct = dislikes / max_d * 100.0

        # --- Отрисовка среднего значения (ПОД барами) ---
        line_x = mean_pct if is_likes else -mean_pct
        # zorder=1 -> позади баров (у баров будет zorder=2)
        ax.axvline(line_x, color=color_mean, linestyle='--', linewidth=1.2, zorder=1)

        # Рисуем бары поверх линии
        ax.barh(y, likes_pct, height=0.6, color=color_like, edgecolor='none', zorder=2)
        ax.barh(y, -dislikes_pct, height=0.6, color=color_dislike, edgecolor='none', zorder=2)

        ax.axvline(0, color='black', lw=1, zorder=1.5)

        # --- Подпись для среднего ---
        # Ставим текст на самом верху графика, чтобы он не пересекался с барами
        y_text_pos = len(df) - 0.2
        align = 'left' if is_likes else 'right'
        offset = 1.5 if is_likes else -1.5

        ax.text(
            line_x + offset, y_text_pos,
            f'Среднее: {mean_abs:.0f}',
            color=color_mean,
            fontsize=9,          # Уменьшили шрифт на 1 пункт (было 10)
            fontweight='bold',
            va='bottom',         # Выравниваем по нижнему краю текста (чтобы рос вверх)
            ha=align,
            zorder=3             # Текст поверх всего
        )

        ax.set_ylim(-0.6, len(df) + 0.1) # Чуть добавили места сверху для текста
        ax.set_yticks([])
        ax.set_title(title_text, loc='left', fontsize=13, fontweight='bold', pad=10)

        # Текст внутри баров
        MAX_CHARS = 58
        def fit_title(t, bar_pct):
            if bar_pct <= 0: return ''
            k = max(3, int(MAX_CHARS * bar_pct / 100.0))
            return t[:k] + '…' if len(t) > k else t

        for i, (t, lp, dp) in enumerate(zip(titles, likes_pct, dislikes_pct)):
            if lp >= dp and lp > 0:
                ax.text(lp * 0.5, i, fit_title(t, lp), va='center', ha='center', color='white', fontsize=10, fontweight='bold', zorder=3)
            elif dp > 0:
                ax.text(-dp * 0.5, i, fit_title(t, dp), va='center', ha='center', color='white', fontsize=10, fontweight='bold', zorder=3)

        # Абсолютные числа на концах
        pad = 1.5
        for i, l in enumerate(likes):
            if l > 0:
                ax.text(likes_pct[i] + pad, i, f'{int(l)}', va='center', ha='left', fontsize=11, fontweight='bold', color=color_like, zorder=3)
        for i, d in enumerate(dislikes):
            if d > 0:
                ax.text(-dislikes_pct[i] - pad, i, f'{int(d)}', va='center', ha='right', fontsize=11, fontweight='bold', color=color_dislike, zorder=3)

        # Оформление
        ax.grid(axis='x', linestyle='--', alpha=0.3, zorder=0)
        ax.set_axisbelow(True)
        for side in ('top', 'right', 'left'):
            ax.spines[side].set_visible(False)

    # ---------- 4. Рисуем ----------
    draw_panel(
        ax1, top_likes, 'max_likes', f'Статьи: топ-{topN} по ЛАЙКАМ',
        ascending=True, mean_pct=mean_likes_pct, mean_abs=mean_likes_abs, is_likes=True
    )

    draw_panel(
        ax2, top_dislikes, 'max_dislikes', f'Статьи: топ-{topN} по ДИЗЛАЙКАМ',
        ascending=False, mean_pct=mean_dislikes_pct, mean_abs=mean_dislikes_abs, is_likes=False
    )

    # Настройка общей оси X
    ax2.xaxis.set_major_formatter(FuncFormatter(lambda x, _: f'{int(abs(x))}%'))
    ax2.set_xlim(-115, 115)
    ax2.set_xlabel('% от глобального максимума (числа на барах — абсолютные голоса)', fontsize=11)

    plt.tight_layout()

    chart_path = None
    if saving:
        chart_path = saving_results(
            chart=plt, date_from=date_from, date_to=date_to, output_folder=output_folder,
            chart_fname_prefix=fname_prefix
        )
        plt.close('all')
    else:
        plt.show()

    return chart_path


# ----- theme 4: cyberpank dark -----

def draw_arts_dis_likes_cp_dark(common_df, topN=3, date_from=None, date_to=None,
                           saving=False, output_folder=None,
                           fname_prefix='top_articles_lk_dslk'):
    '''
    симпатишно отрисовываем топ по лайкам и дизам с
    заголовками статей.
    тема #4, этакая киберпанковская :)
    вся механика матплотлиба - иишная
    '''

    # ... (Блок 1: Агрегация и подготовка данных остается без изменений) ...
    # agg_df, top_likes, top_dislikes, max_l, max_d, mean_likes_pct, mean_dislikes_pct
    # ---------- 1. Агрегация ----------
    agg_df = (
        common_df.groupby(['article_id'], as_index=False)
        .agg(
            max_likes=('votes_likes', 'max'),
            max_dislikes=('votes_dislikes', 'max'),
            mean_total_votes=('votes_total', 'mean'),
        )
    )

    top_likes = (
        agg_df.sort_values(['max_likes', 'mean_total_votes'], ascending=False)
            .head(topN).copy()
    )
    top_dislikes = (
        agg_df.sort_values(['max_dislikes', 'mean_total_votes'], ascending=False)
            .head(topN).copy()
    )

    # ---------- 2. Названия статей ----------
    title_map = (
        common_df.set_index('article_id')['title']
    )
    top_likes['title'] = top_likes['article_id'].map(title_map).fillna('Без названия')
    top_dislikes['title'] = top_dislikes['article_id'].map(title_map).fillna('Без названия')

    # Глобальные максимумы для нормировки
    max_l = agg_df['max_likes'].max() if agg_df['max_likes'].max() > 0 else 1.0
    max_d = agg_df['max_dislikes'].max() if agg_df['max_dislikes'].max() > 0 else 1.0

    # ---------- 2.1. Средние значения по ВСЕМ статьям ----------
    mean_likes_abs = common_df['votes_likes'].mean()
    mean_dislikes_abs = common_df['votes_dislikes'].mean()

    mean_likes_pct = (mean_likes_abs / max_l) * 100.0
    mean_dislikes_pct = (mean_dislikes_abs / max_d) * 100.0

    # --- НАСТРОЙКИ ТЕМЫ (HIGH-TECH HARMONIOUS) ---
    BG_COLOR = '#050505'       # Почти черный
    TEXT_COLOR = '#F0F0F0'     # Белый
    COLOR_LIKE = '#00F0FF'     # Неоновый циан (Cyan)
    COLOR_DISLIKE = '#B13BFF'  # Неоновый фиолетовый (Purple) - гармонирует с цианом - другой вариант - оранж - тоже круто FF8C00
    COLOR_DISLIKE_2 = '#FF8C00'
    COLOR_MEAN = '#FFB300'     # Янтарный (акцент)
    GRID_COLOR = '#1A1A1A'     # Темно-серая сетка

    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(14, 9), sharex=True)
    fig.patch.set_facecolor(BG_COLOR)
    fig.subplots_adjust(hspace=0.15)

    def draw_panel(ax, df, sort_col, title_text, ascending, mean_pct, mean_abs, is_likes):
        ax.set_facecolor(BG_COLOR)

        df = df.sort_values(sort_col, ascending=ascending).reset_index(drop=True)
        likes, dislikes = df['max_likes'].to_numpy(dtype=float), df['max_dislikes'].to_numpy(dtype=float)
        titles, y = df['title'].astype(str).to_numpy(), np.arange(len(df))
        likes_pct, dislikes_pct = likes / max_l * 100.0, dislikes / max_d * 100.0

        # Линия среднего (как лазерный прицел)
        line_x = mean_pct if is_likes else -mean_pct
        ax.axvline(line_x, color=COLOR_MEAN, linestyle=(0, (4, 4)), linewidth=1.5, alpha=0.8, zorder=1)

        # Бары: делаем заливку полупрозрачной, а обводку яркой
        # Это создает эффект "стекла" или неоновой трубки
        ax.barh(y, likes_pct, height=0.45, color=COLOR_LIKE, edgecolor=COLOR_LIKE,
                linewidth=1.5, alpha=0.15, zorder=2)
        ax.barh(y, -dislikes_pct, height=0.45, color=COLOR_DISLIKE, edgecolor=COLOR_DISLIKE,
                linewidth=1.5, alpha=0.15, zorder=2)

        # Тонкая яркая линия по краю бара (для эффекта свечения)
        ax.barh(y, likes_pct, height=0.45, color='none', edgecolor=COLOR_LIKE,
                linewidth=1.5, zorder=3)
        ax.barh(y, -dislikes_pct, height=0.45, color='none', edgecolor=COLOR_DISLIKE,
                linewidth=1.5, zorder=3)

        ax.axvline(0, color=TEXT_COLOR, lw=1, zorder=1.5, alpha=0.3)

        # Текст среднего значения
        y_text_pos = len(df) - 0.1
        align = 'left' if is_likes else 'right'
        offset = 1.5 if is_likes else -1.5

        ax.text(line_x + offset, y_text_pos, f' AVG: {mean_abs:.0f} ',
                color=COLOR_MEAN, fontsize=10, fontfamily='monospace', fontweight='bold', va='center', ha=align, zorder=3,
                bbox=dict(facecolor=BG_COLOR, edgecolor=COLOR_MEAN, boxstyle='square,pad=0.2', alpha=0.9))

        ax.set_ylim(-0.6, len(df) + 0.1)
        ax.set_yticks([])
        ax.set_title(title_text, loc='left', fontsize=14, fontfamily='monospace', fontweight='bold', color=TEXT_COLOR, pad=15)

        # Текст внутри баров
        MAX_CHARS = 55
        def fit_title(t, bar_pct):
            if bar_pct <= 0: return ''
            k = max(3, int(MAX_CHARS * bar_pct / 100.0))
            return t[:k] + '…' if len(t) > k else t

        for i, (t, lp, dp) in enumerate(zip(titles, likes_pct, dislikes_pct)):
            if lp >= dp and lp > 0:
                # решил сделать здесь шрифт monospace, roboto сделал в светлой теме, остальные - дефолтный фонт
                ax.text(lp * 0.5, i, fit_title(t, lp), va='center', ha='center', color=TEXT_COLOR, fontfamily='monospace', fontsize=11, fontweight='bold', zorder=4)
            elif dp > 0:
                ax.text(-dp * 0.5, i, fit_title(t, dp), va='center', ha='center', color=TEXT_COLOR, fontfamily='monospace', fontsize=11, fontweight='bold', zorder=4)

        # Цифры на концах (со свечением) - эффект минимальный, можно убрать
        pad = 1.5
        text_effect = [path_effects.withStroke(linewidth=2, foreground=BG_COLOR)]

        for i, l in enumerate(likes):
            if l > 0:
                txt = ax.text(likes_pct[i] + pad, i, f'{int(l)}', va='center', ha='left',
                            fontsize=11, fontfamily='monospace', fontweight='bold', color=COLOR_LIKE, zorder=4)
                txt.set_path_effects(text_effect)

        for i, d in enumerate(dislikes):
            if d > 0:
                txt = ax.text(-dislikes_pct[i] - pad, i, f'{int(d)}', va='center', ha='right',
                            fontsize=11, fontfamily='monospace', fontweight='bold', color=COLOR_DISLIKE, zorder=4)
                txt.set_path_effects(text_effect)

        # Оформление осей
        ax.grid(axis='x', linestyle='-', color=GRID_COLOR, alpha=1.0, zorder=0)
        ax.grid(axis='y', visible=False)
        ax.set_axisbelow(True)

        for side in ('top', 'right', 'left'):
            ax.spines[side].set_visible(False)
        ax.spines['bottom'].set_color(GRID_COLOR)
        ax.tick_params(axis='x', colors=TEXT_COLOR, labelsize=10)

    draw_panel(ax1, top_likes, 'max_likes', '>> TOP LIKES', True, mean_likes_pct, mean_likes_abs, True)
    draw_panel(ax2, top_dislikes, 'max_dislikes', '>> TOP DISLIKES', False, mean_dislikes_pct, mean_dislikes_abs, False)

    # Завершаем X-ось
    ax2.xaxis.set_major_formatter(FuncFormatter(lambda x, _: f'{int(abs(x))}%'))
    ax2.set_xlim(-115, 115)
    ax2.set_xlabel('% OF GLOBAL MAXIMUM', fontsize=11, fontfamily='monospace', color=TEXT_COLOR)

    plt.tight_layout()

    chart_path = None
    if saving:
        chart_path = saving_results(
            chart=plt, date_from=date_from, date_to=date_to, output_folder=output_folder,
            chart_fname_prefix=fname_prefix
        )
        plt.close('all')
    else:
        plt.show()

    return chart_path


# ----- theme 5: cyberpank light -----

def draw_arts_dis_likes_cp_light(common_df, topN=3, date_from=None, date_to=None,
                           saving=False, output_folder=None,
                           fname_prefix='top_articles_lk_dslk'):

    '''
    симпатишно отрисовываем топ по лайкам и дизам с
    заголовками статей.
    тема #5, киберпанковская - светлый вариант
    вся механика матплотлиба - иишная
    '''
# ... (Блок 1: Агрегация и подготовка данных остается без изменений) ...

    agg_df = (
        common_df.groupby(['article_id'], as_index=False)
        .agg(
            max_likes=('votes_likes', 'max'),
            max_dislikes=('votes_dislikes', 'max'),
            mean_total_votes=('votes_total', 'mean'),
        )
    )

    top_likes = (
        agg_df.sort_values(['max_likes', 'mean_total_votes'], ascending=False)
            .head(topN).copy()
    )
    top_dislikes = (
        agg_df.sort_values(['max_dislikes', 'mean_total_votes'], ascending=False)
            .head(topN).copy()
    )

    # ---------- 2. Названия статей ----------
    title_map = (
        common_df.set_index('article_id')['title']
    )
    top_likes['title'] = top_likes['article_id'].map(title_map).fillna('Без названия')
    top_dislikes['title'] = top_dislikes['article_id'].map(title_map).fillna('Без названия')

    # Глобальные максимумы для нормировки
    max_l = agg_df['max_likes'].max() if agg_df['max_likes'].max() > 0 else 1.0
    max_d = agg_df['max_dislikes'].max() if agg_df['max_dislikes'].max() > 0 else 1.0

    # ---------- 2.1. Средние значения по ВСЕМ статьям ----------
    mean_likes_abs = common_df['votes_likes'].mean()
    mean_dislikes_abs = common_df['votes_dislikes'].mean()

    mean_likes_pct = (mean_likes_abs / max_l) * 100.0
    mean_dislikes_pct = (mean_dislikes_abs / max_d) * 100.0

    # --- НАСТРОЙКИ ТЕМЫ (LIGHT HIGH-TECH) ---
    BG_COLOR = '#F0F4F8'       # Светлый холодный серо-голубой (не чисто белый)
    TEXT_COLOR = '#1A1A1A'     # Почти черный для отличного контраста
    COLOR_LIKE = '#0077B6'     # Глубокий синий/циан
    COLOR_DISLIKE = '#7209B7'  # Насыщенный фиолетовый
    COLOR_MEAN = '#F77F00'     # Яркий оранжевый (акцент)
    GRID_COLOR = '#D3D9E0'     # Светло-серая сетка

    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(14, 9), sharex=True)
    fig.patch.set_facecolor(BG_COLOR)
    fig.subplots_adjust(hspace=0.15)

    def draw_panel(ax, df, sort_col, title_text, ascending, mean_pct, mean_abs, is_likes):
        ax.set_facecolor(BG_COLOR)

        df = df.sort_values(sort_col, ascending=ascending).reset_index(drop=True)
        likes, dislikes = df['max_likes'].to_numpy(dtype=float), df['max_dislikes'].to_numpy(dtype=float)
        titles, y = df['title'].astype(str).to_numpy(), np.arange(len(df))
        likes_pct, dislikes_pct = likes / max_l * 100.0, dislikes / max_d * 100.0

        # Линия среднего (как лазерный прицел)
        line_x = mean_pct if is_likes else -mean_pct
        ax.axvline(line_x, color=COLOR_MEAN, linestyle=(0, (4, 4)), linewidth=1.5, alpha=0.9, zorder=1)

        # Бары: делаем заливку очень светлой, а обводку — насыщенной
        # На светлом фоне это создаст эффект "чертежа" или HUD-схемы
        ax.barh(y, likes_pct, height=0.45, color=COLOR_LIKE, edgecolor=COLOR_LIKE,
                linewidth=1.5, alpha=0.1, zorder=2)
        ax.barh(y, -dislikes_pct, height=0.45, color=COLOR_DISLIKE, edgecolor=COLOR_DISLIKE,
                linewidth=1.5, alpha=0.1, zorder=2)

        # Четкая обводка бара
        ax.barh(y, likes_pct, height=0.45, color='none', edgecolor=COLOR_LIKE,
                linewidth=1.5, zorder=3)
        ax.barh(y, -dislikes_pct, height=0.45, color='none', edgecolor=COLOR_DISLIKE,
                linewidth=1.5, zorder=3)

        ax.axvline(0, color=TEXT_COLOR, lw=1, zorder=1.5, alpha=0.2)

        # Текст среднего значения
        y_text_pos = len(df) - 0.1
        align = 'left' if is_likes else 'right'
        offset = 1.5 if is_likes else -1.5

        ax.text(line_x + offset, y_text_pos, f' AVG: {mean_abs:.0f} ',
                color=COLOR_MEAN, fontsize=9, fontfamily='monospace', fontweight='bold', va='bottom', ha=align, zorder=3,
                bbox=dict(facecolor=BG_COLOR, edgecolor=COLOR_MEAN, boxstyle='square,pad=0.2', alpha=1.0, lw=1.5))

        ax.set_ylim(-0.6, len(df) + 0.1)
        ax.set_yticks([])
        ax.set_title(title_text, loc='left', fontsize=14, fontfamily='monospace', fontweight='bold', color=TEXT_COLOR, pad=15)

        if 'Roboto Condensed' in fm.get_font_names():
            fonttitles = 'Roboto Condensed'
            fonttitles_size = 13
            # кол-во символов в тайте зависит от шрифта
            MAX_CHARS = 60
        else:
            fonttitles = 'monospace'
            MAX_CHARS = 55
            fonttitles_size = 11

        def fit_title(t, bar_pct):
            if bar_pct <= 0: return ''
            k = max(3, int(MAX_CHARS * bar_pct / 100.0))
            return t[:k] + '…' if len(t) > k else t

        for i, (t, lp, dp) in enumerate(zip(titles, likes_pct, dislikes_pct)):
            if lp >= dp and lp > 0:
                ax.text(lp * 0.5, i, fit_title(t, lp), va='center', fontfamily=fonttitles, ha='center', color=TEXT_COLOR, fontsize=fonttitles_size, fontweight='bold', zorder=4)
            elif dp > 0:
                ax.text(-dp * 0.5, i, fit_title(t, dp), va='center', fontfamily=fonttitles, ha='center', color=TEXT_COLOR, fontsize=fonttitles_size, fontweight='bold', zorder=4)

        # Цифры на концах
        pad = 1.5
        for i, l in enumerate(likes):
            if l > 0:
                txt = ax.text(likes_pct[i] + pad, i, f'{int(l)}', va='center', ha='left',
                            fontsize=11, fontfamily='monospace', fontweight='bold', color=COLOR_LIKE, zorder=4)

        for i, d in enumerate(dislikes):
            if d > 0:
                txt = ax.text(-dislikes_pct[i] - pad, i, f'{int(d)}', va='center', ha='right',
                            fontsize=11, fontfamily='monospace', fontweight='bold', color=COLOR_DISLIKE, zorder=4)

        # Оформление осей
        ax.grid(axis='x', linestyle='-', color=GRID_COLOR, alpha=1.0, zorder=0)
        ax.grid(axis='y', visible=False)
        ax.set_axisbelow(True)

        for side in ('top', 'right', 'left'):
            ax.spines[side].set_visible(False)
        ax.spines['bottom'].set_color(GRID_COLOR)
        ax.tick_params(axis='x', colors=TEXT_COLOR, labelsize=10)

    draw_panel(ax1, top_likes, 'max_likes', '>> TOP LIKES', True, mean_likes_pct, mean_likes_abs, True)
    draw_panel(ax2, top_dislikes, 'max_dislikes', '>> TOP DISLIKES', False, mean_dislikes_pct, mean_dislikes_abs, False)

    # Завершаем X-ось
    ax2.xaxis.set_major_formatter(FuncFormatter(lambda x, _: f'{int(abs(x))}%'))
    ax2.set_xlim(-115, 115)
    ax2.set_xlabel('% OF GLOBAL MAXIMUM', fontsize=11, fontfamily='monospace', color=TEXT_COLOR)

    plt.tight_layout()
    chart_path = None
    if saving:
        chart_path = saving_results(
            chart=plt, date_from=date_from, date_to=date_to, output_folder=output_folder,
            chart_fname_prefix=fname_prefix
        )
        plt.close('all')
    else:
        plt.show()

    return chart_path


def making_online_report(path_to_report):
    '''
    забираем репорт Анализатора с Кэггл и запуливаем его на Гитхаб в особый репо, который 
    доступен как онлайн-сайт (не зря ж в хтмл всё сохраняли). Почти полностью гуглоИИшная работа, 
    спасибо ему :)
    На входе:
    path_to_report - относит. путь до отчёта (без кэгл/воркинг и т. п.)
    '''

    # Путь к вашей сгенерированной папке на Kaggle (например, '/kaggle/working/2026_12_10')
    LOCAL_REPORT_DIR = Path(f"/kaggle/working/{path_to_report}")
    REPO_DIR = Path("/kaggle/working/gh_repo")
    
    # 2. Клонируем репозиторий (с --depth 1, чтобы не качать тяжелую историю старых картинок)
    if REPO_DIR.exists():
        shutil.rmtree(REPO_DIR)
    
    repo_url = f"https://{TOKEN}@github.com/{GITHUB_USER}/{REPO_NAME}.git"
    subprocess.run(
        ["git", "clone", "--depth", "1", repo_url, str(REPO_DIR)], check=True
    )
    
    # 3. Копируем всю папку с датой и вложенной by_channels в репозиторий
    target_dir = REPO_DIR / path_to_report
    if target_dir.exists():
        shutil.rmtree(target_dir)
    shutil.copytree(LOCAL_REPORT_DIR, target_dir)
    
    # 4. Обновляем корневой index.html с красивыми {по мнению ИИ )} карточками (под папку reports/)
    index_file = REPO_DIR / "index.html"
    
    if index_file.exists():
        html = index_file.read_text(encoding="utf-8")
    else:
        html = """<!DOCTYPE html>
    <html lang="ru">
    <head>
        <meta charset="utf-8">
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <title>Архив аналитических отчетов</title>
        <style>
            :root {
                --bg: #f4f6f9;
                --card-bg: #ffffff;
                --text-main: #1e293b;
                --text-muted: #64748b;
                --headtext: #A468D5;
                --accent: #A468D5;
                --border: #e2e8f0;
            }
            body {
                font-family: "Segoe UI", Roboto, system-ui, -apple-system, BlinkMacSystemFont, sans-serif;
                background-color: var(--bg);
                color: var(--text-main);
                margin: 0;
                padding: 40px 20px;
            }
            .container {
                max-width: 1000px;
                margin: 0 auto;
            }
            header {
                margin-bottom: 32px;
                border-bottom: 1px solid var(--border);
                padding-bottom: 16px;
            }
            h1 {
                margin: 0 0 8px 0;
                font-size: 26px;
                font-weight: 700;
                color: var(--headtext);
            }
            .subtitle {
                margin: 10;
                color: var(--text-muted);
                font-size: 15px;
                font-family: Courier;
            }
            .grid {
                display: grid;
                grid-template-columns: repeat(auto-fill, minmax(240px, 1fr));
                gap: 20px;
            }
            .card {
                background: var(--card-bg);
                border: 1px solid var(--border);
                border-radius: 12px;
                padding: 20px;
                text-decoration: none;
                color: inherit;
                display: flex;
                flex-direction: column;
                justify-content: space-between;
                transition: transform 0.15s ease, box-shadow 0.15s ease, border-color 0.15s ease;
                box-shadow: 0 2px 6px rgba(0, 0, 0, 0.03);
            }
            .card:hover {
                transform: translateY(-3px);
                box-shadow: 0 10px 20px rgba(0, 0, 0, 0.07);
            }
            .card-header {
                display: flex;
                align-items: center;
                justify-content: space-between;
                margin-bottom: 12px;
            }
            .folder-icon {
                font-size: 24px;
            }
            .badge {
                background: #eff6ff;
                color: var(--accent);
                font-size: 12px;
                font-weight: 600;
                padding: 4px 8px;
                border-radius: 6px;
            }
            .card-date {
                font-size: 19px;
                font-weight: 700;
                margin-bottom: 4px;
            }
            .card-folder {
                font-size: 13px;
                color: var(--text-muted);
                font-family: monospace;
            }
        </style>
    </head>
    <body>
        <div class="container">
            <header>
                <h1>(beta) Результаты работы Анализатора</h1>
                <p class="subtitle">Выберите дату запуска, чтобы открыть полный отчёт с циферками и графичками</p>
            </header>
            <div class="grid">
    <!-- CARDS_START -->
            </div>
        </div>
    </body>
    </html>"""
    
    # Превращаем '2026_12_14' в читаемый формат '14.12.2026'
    
    # Извлекаем чистое имя папки с датой (например, '2026_12_14'), даже если передано 'reports/2026_12_14'
    clean_date_folder = Path(path_to_report).name
    
    # Превращаем '2026_12_14' в читаемый формат '14.12.2026'
    parts = clean_date_folder.split("_")
    readable_date = (
        f"{parts[2]}.{parts[1]}.{parts[0]}" if len(parts) == 3 else clean_date_folder
    )
    
    # Формируем единый чистый путь без дублирования 'reports/'
    report_rel_path = f"reports/{clean_date_folder}/final_report.html"
    
    card_html = f"""            <a href="{report_rel_path}" class="card">
                    <div class="card-header">
                        <span class="folder-icon">📈</span>
                        <span class="badge">Отчёт</span>
                    </div>
                    <div>
                        <div class="card-date">{readable_date}</div>
                        <div class="card-folder">/reports/{clean_date_folder}</div>
                    </div>
                </a>\n"""
    
    marker = "<!-- CARDS_START -->\n"
    if report_rel_path not in html and marker in html:
        html = html.replace(marker, f"{marker}{card_html}")
        index_file.write_text(html, encoding="utf-8")
    
    
    # 5. Коммитим и пушим всё разом
    subprocess.run(
        ["git", "config", "user.email", "bot@kaggle.com"], cwd=REPO_DIR, check=True
    )
    subprocess.run(
        ["git", "config", "user.name", "Kaggle Bot"], cwd=REPO_DIR, check=True
    )
    subprocess.run(["git", "add", "."], cwd=REPO_DIR, check=True)
    subprocess.run(
        ["git", "commit", "-m", f"Added reports for {path_to_report}"],
        cwd=REPO_DIR,
        check=True,
    )
    subprocess.run(["git", "push"], cwd=REPO_DIR, check=True)

    weblink = f'https://{GITHUB_USER.lower()}.github.io/{REPO_NAME}/{path_to_report}/final_report.html'

    return weblink