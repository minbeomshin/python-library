import configparser


class ConfigUtils:
    @staticmethod
    def config_parser(config_file) -> dict:
        config = configparser.ConfigParser()
        # read()는 열지 못한 파일(없음·권한 없음)을 오류 없이 건너뛰어 빈 결과를 내므로 직접 연다
        with open(config_file) as f:
            config.read_file(f)

        options = dict()
        for section in config.sections():
            for option in config.options(section):
                value = config.get(section, option)
                options[(section, option)] = value

        return options
