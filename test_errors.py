# from abc import ABC, abstractmethod


# # ==========================================================================
# # 1. Erro com Classe Abstrata / Interface
# # ==========================================================================
# class MinerInterface(ABC):
#     @abstractmethod
#     def mine_data(self) -> str:
#         pass


# # Erro: Esta classe não implementa o método abstrato 'mine_data'
# class ConcreteMiner(MinerInterface):
#     pass


# # Erro: Mypy deve acusar que não é possível instanciar classe abstrata
# miner = ConcreteMiner()


# # ==========================================================================
# # 2. Incompatibilidade de Tipos nos Parâmetros
# # ==========================================================================
# def greet(name: str) -> str:
#     return f"Olá, {name}!"


# # Erro: Passando um inteiro para um parâmetro que espera string
# greet(12345)


# # ==========================================================================
# # 3. Retorno Incorreto de Tipo
# # ==========================================================================
# def get_user_id() -> int:
#     # Erro: Prometeu retornar int mas está retornando string
#     return "ID_999"


# # ==========================================================================
# # 4. Acessando atributo de um tipo que pode ser None (Optional)
# # ==========================================================================
# def uppercase_message(message: str | None) -> str:
#     # Erro: message pode ser None, logo .upper() pode falhar.
#     # Mypy deve pedir para checar 'if message is not None:' antes.
#     return message.upper()


# # ==========================================================================
# # 5. Sobrescrita de Método com Assinatura Incompatível
# # ==========================================================================
# class Animal:
#     def make_sound(self, volume: int) -> None:
#         pass


# class Dog(Animal):
#     # Erro: Assinatura incompatível com a classe mãe (faltando o parâmetro
# volume)
#     def make_sound(self) -> None:
#         print("Au au")
