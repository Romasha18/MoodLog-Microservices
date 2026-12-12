
import unittest


class PipelineFailureDemo(unittest.TestCase):
    def test_intentional_failure(self):
        self.fail("Intentional failure for CI/CD demonstration")


if __name__ == "__main__":
    unittest.main()
