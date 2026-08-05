import { MutationCache, QueryCache, QueryClient } from "@tanstack/react-query";
import { toast } from "sonner";

// Extend TanStack Query meta types for type-safe custom properties
declare module "@tanstack/react-query" {
  interface Register {
    queryMeta: {
      skipErrorToast?: boolean;
    };
    mutationMeta: {
      skipErrorToast?: boolean;
    };
  }
}

function createQueryClient() {
  return new QueryClient({
    defaultOptions: {
      queries: {
        staleTime: 60 * 1000,
        gcTime: 5 * 60 * 1000,
        retry: (failureCount, error) => {
          if (error instanceof Error) {
            const status = (error as any).status;
            if (status === 401 || status === 403 || status === 404) {
              return false;
            }
          }
          return failureCount < 2;
        },
        refetchOnWindowFocus: false,
        refetchOnReconnect: true,
      },
      mutations: {
        retry: false,
        onError: (error) => {
          console.error({ error });
        },
      },
    },
    queryCache: new QueryCache({
      onError: (error, query) => {
        if (query.meta?.skipErrorToast) {
          return;
        }

        const message =
          error instanceof Error ? error.message : "An error occurred";

        toast.error(`Error: ${message}`, {
          action: {
            label: "Retry",
            onClick: () => {
              query.invalidate();
            },
          },
        });
      },
    }),
    mutationCache: new MutationCache({
      onError: (error, _variables, _context, mutation) => {
        if (mutation.meta?.skipErrorToast) {
          return;
        }

        const message =
          error instanceof Error ? error.message : "An error occurred";
        toast.error(`Error: ${message}`);
      },
    }),
  });
}

export const queryClient = createQueryClient();
