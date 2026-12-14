# цветовые схемы вывода сложных графиков

COLOR_THEMES = {
    'DarkBlue': {
        'fig_facecolor': '#151515',
        'ax_facecolor': '#151515',
        'color_main': '#dbeadd',     # цвет основного бара
        'color_sec': '#1e3a8a',    # цвет доп. бара
        'title_color': 'white',     # цвет заголовка
        'ylabel_color': '#DBCEC3',      # цвет подписей по оси игрек
        'xlabel_color': 'white',
        'xticklabels_color': 'white',        # цвет названий тиков (подписи к шкале) по оси Х
        'yticklabels_color': '#DDDDCF',
        'medianline_color': 'white',    # цвет линии медианы
        'axspines_color': '#DDDDCF',      # цвет осей Х У
        'ytick_color': '#DDDDCF',   # цвет тиков (засечки по оси) по оси игрек
        'xtick_color': 'white',
        'barlabel_color': 'white',  # цвет чисел над барами
        'legend_color': '#DBCEC3', # цвет текста легенды

        'legend_facecolor': '#587EE4', # заливка блока легенды
        'legend_edgecolor': '#8091E5', # цвет рамки легенды

        'title_fontsize': 12, # размер текста заголовка
        'ylabel_fontsize': 11,  # размер названия оси У
        'xlabel_fontsize': 8,
    },

        'MrBrown': {
        'fig_facecolor': '#4A2718',
        'ax_facecolor': '#4A2718',
        'color_main': '#DDDDCF',     # цвет основного бара
        'color_sec': '#B98E61',    # цвет доп. бара
        'title_color': '#DBCEC3',     # цвет заголовка
        'ylabel_color': '#DBCEC3',      # цвет подписей по оси игрек
        'xlabel_color': 'white',
        'xticklabels_color': '#DBCEC3',        # цвет названий тиков (подписи к шкале) по оси Х
        'yticklabels_color': '#DBCEC3',
        'medianline_color': 'white',    # цвет линии медианы
        'axspines_color': '#CDB0A1',      # цвет осей Х У
        'ytick_color': '#DBCEC3',   # цвет тиков (засечки по оси) по оси игрек
        'xtick_color': '#DBCEC3',
        'barlabel_color': 'white',  # цвет чисел над барами
        'legend_color': '#DBCEC3', # цвет текста легенды
        'legend_facecolor': '#3c3c3c', # заливка блока легенды
        'legend_edgecolor': '#555555', # цвет рамки легенды

        'title_fontsize': 12, # размер текста заголовка
        'ylabel_fontsize': 11,  # размер названия оси У
        'xlabel_fontsize': 8,
    }

}


# цветовые схемы для сохранения html-табличек

TB_COLORS = {
    'greeny': {  # тёмный green upd.15.11 переставил на 1 место, чтобы по цвету совпало с футболом, а синий с хоккеем :)) баскет типа красный мяч. см. сводку тэгов по каналам
        'pg_light': '#73CC80',
        'pg_satur': '#2D3F54',
        'url_color': '#4fa3de',
        },
    'bluey': {  # дефолтная
        'pg_light': '#D6EAF8',   # диапазон цвета "прогресс-баров", светло-голубой (минимум)
        'pg_satur': '#1A5CAB',   # диапазон цвета "прогресс-баров", насыщенный синий (максимум колонки)
        'url_color': '#4fa3de',
        },
    'bricks': {  # кирпичный reddish
        'pg_light': '#D9A577',
        'pg_satur': '#A60321',
        'url_color': '#84949f',  # урл тут сероватый
        },
    'olive': {  # тёмный olive
        'pg_light': '#9E9A6F',
        'pg_satur': '#383621',
        'url_color': '#4fa3de',
        },
    'pastel_r': {  # сирень пастель - реверсный, то есть максимум не тёмный, а светлый
        'pg_light': '#2A0048',
        'pg_satur': '#DDDDCF',
        'url_color': '#4fa3de',
        },
    'pastel': {  # сирень пастель
        'pg_light': '#DDDDCF',
        'pg_satur': '#2A0048',
        'url_color': '#4fa3de',
        },
    'shady': {  # shades of gray
        'pg_light': '#0D0D0D',
        'pg_satur': '#C2C0B4',
        'url_color': '#4fa3de',
        },

    }