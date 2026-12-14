
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
#  ----- ФУНКЦИИ ПОЛУЧЕНИЯ ДАННЫХ ИЗ БД ИЛИ ИНЕТА -------
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

import time
import math
import random
import requests
import sys
import json
import pandas as pd
import numpy as np
import logging
import re
import regex
import ast
import psycopg2

import matplotlib.pyplot as plt
import matplotlib.font_manager as fm
import matplotlib.ticker as ticker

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

# %% [code]
def sec_to_mn_sec(sec):
    '''
    util для перевода сек в часы, минуты и сек
    '''
    total_seconds = sec
    minutes = total_seconds // 60  # Получаем минуты
    if minutes >= 60:
        hours = minutes // 60
        minutes = minutes % 60
    else:
        hours = 0
    seconds = total_seconds % 60  # Остаток — это секунды
    return int(hours), int(minutes), int(seconds)

def format_duration(sec, days=0):
    '''
    Берём секунды и отдаём форматированную строку вида минуты-секунды,
    например: "102 мин. 17 с."
    days здесь только для таймдельты, которая, поросёнка, выдаёт отдельно секунды и дни
    '''
    hours, min, sec = sec_to_mn_sec(sec)
    if days != 0:
        formatted = str(days)+' д. '
    else:
        formatted = ''
    if hours != 0:
        formatted += f'{hours} ч. '
    if min != 0:
        formatted += f'{min} мин. '
    if sec != 0:
        formatted += f'{sec} c.'
    # else:
    return formatted.strip()

# по факту не юзаю
def emodji_remover(orig_text):
    '''
    убираем из текста всё, что не буквы-цифры-пунктуация и символы вроде $, ^
    упд. так и не стал это юзать, в тайтлах статей эмодзи в основном отображаются
    '''

    # \p{L} — любые буквы, \p{N} — цифры, \p{P} — вся пунктуация, \s — пробелы
    clean_text = regex.sub(r'[^\p{L}\p{N}\p{P}\s$^<>|~`]', '', orig_text).strip()

    return clean_text

# %% [code] {"execution":{"iopub.status.busy":"2026-12-13T08:21:36.308346Z","iopub.execute_input":"2026-12-13T08:21:36.308753Z","iopub.status.idle":"2026-12-13T08:21:36.350186Z","shell.execute_reply.started":"2026-12-13T08:21:36.308715Z","shell.execute_reply":"2026-12-13T08:21:36.349248Z"}}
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

# %% [code]
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
#  ----- ФУНКЦИИ ПОЛУЧЕНИЯ ДАННЫХ ИЗ БД ИЛИ ИНЕТА -------
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~


# ГЛАВНАЯ ФУНКЦИЯ по забиранию данных для анализа из БД

def GetArticlesData(
        db_params, n=None, date_from = None, date_to = None,
        tb_art_briefs=TB_ARTICLE_BRIEFS, tb_art_content=TB_ARTICLE_CONTENT,
        tb_channels=TB_CHANNELS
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
    '''

    conn = psycopg2.connect(**db_params)
    cursor = conn.cursor()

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

        # Преобразуем объекты date/datetime в строку формата 'YYYY-MM-DD'
        date_from_str = date_from.strftime('%Y.%m.%d')
        date_to_str = date_to.strftime('%Y.%m.%d')


        # в этот раз не будем напрягать Питон, а сразу приставим имена каналов вместо их id через sql-merge. Удобно! :)
        # ... и забирать айди каналов не будем, они не нужны, для агрегации имён достаточно

        # ВЕРНУЛ НАЗАД, дата за сегодня всё равно сохр. апд20.11 ВАЖНО! заменил between на полуоткрытый интервал, потому что по факту выходила на неделя, а 8 дней! сейчас точные 7, текущий день не считается
        sql_query = f'''
        SELECT ac.article_id, ab.authors_id, ab.title, ab.published_at, ac.chars_count,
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
        SELECT ac.article_id, ab.authors_id, ab.title, ab.published_at, ac.chars_count,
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
            if verbose: print('Обработано id статей:', end=' ')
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
            # df_to_html(table)
        except Exception as e:
            print(f'ВАЖНО: Не получилось сохранить табличку {filename_table}, \nошибка: {e}')
            print(traceback.format_exc())

    # return (fpath, fpath_tb)
    return (filename_chart, filename_table)